import logging
import random
import shutil
import sqlite3
import struct
from pathlib import Path
import sys
from typing import Any, Dict, List, Literal, Optional, Set, Tuple
import duckdb
import pyproj
from data_processing.file_paths import FilePaths
from data_processing.gpkg_utils import blob_to_geometry, convert_to_5070
from shapely.geometry import Point, LineString, Polygon
from shapely.geometry.base import BaseGeometry
from shapely.ops import transform
from shapely.wkb import loads
import pickle
from functools import cache
from time import perf_counter
import multiprocessing

logger = logging.getLogger(__name__)

@cache
def get_catid_list() -> List[str]:
    """
    Get a list of all catids in the hydrofabric geopackage.

    Returns:
        List[str]: List of catids.
    """
    with sqlite3.connect(FilePaths.conus_hydrofabric) as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT DISTINCT d.divide_id FROM divides d")
        catid_list = [row[0] for row in cursor.fetchall()]
    return catid_list

def get_geoms_for_catids(catid_list: List[str]) -> Dict[str, BaseGeometry]:
    """
    Get geometries for a list of catids.

    Args:
        catid_list (List[str]): List of catids.
    
    Returns:
        Dict[str, BaseGeometry]: Dictionary mapping catid to geometry.
    """
    geoms = {}
    with sqlite3.connect(FilePaths.conus_hydrofabric) as conn:
        cursor = conn.cursor()
        ids = [f"'{catid}'" for catid in catid_list]  # Ensure catids are quoted for SQL
        cursor.execute(
            f"SELECT d.divide_id, d.geom FROM divides d WHERE d.divide_id IN ({','.join(ids)})"
        )
        for row in cursor.fetchall():
            catid, geom_blob = row
            geom = blob_to_geometry(geom_blob)
            geoms[catid] = geom
    return geoms

def get_adjacency_candidates_for_catid(catid: str, geom: BaseGeometry) -> List[str]:
    """
    Get a list of candidate catids that may share a border with the given catid.

    Args:
        catid (str): The catid to check.
        geom (BaseGeometry): The geometry of the catid.
    
    Returns:
        List[str]: List of candidate catids that may share a border.
    """
    # Note: The following methods did not work:
    # 1. Using spatialite functions in sqlite3: It is nearly impossible to get spatialite working with sqlite3 in Python
    # 2. Using duckdb with geopackage: DuckDB fails to correctly identify the geometry column's type, and so is completely unable to use any geometry data.
    
    with sqlite3.connect(FilePaths.conus_hydrofabric) as conn:
        cursor = conn.cursor()
        # Get the bounding box of the geometry
        minx, miny, maxx, maxy = geom.bounds
        # Select geometries that intersect the bounding box of the given geometry, excluding the given catid itself
        # Since we can't use any geometry functions, we can try to use the R-tree index to find candidates
        # based on the bounding boxes.
        # Relevant from the rtree_divides_geom table: id, minx, maxx, miny, maxy
        # Case 1 (Corner 1): r.minx is between minx and maxx, and r.miny is between miny and maxy
        #   This indicates that the left-bottom corner of the candidate geometry is inside the bounding box of the given geometry.
        # Case 2 (Corner 2): r.maxx is between minx and maxx, and r.maxy is between miny and maxy
        #   This indicates that the right-top corner of the candidate geometry is inside the bounding box of the given geometry.
        # Case 3 (Corner 3): r.minx is between minx and maxx, and r.maxy is between miny and maxy
        #   This indicates that the left-top corner of the candidate geometry is inside the bounding box of the given geometry.
        # Case 4 (Corner 4): r.maxx is between minx and maxx, and r.miny is between miny and maxy
        #   This indicates that the right-bottom corner of the candidate geometry is inside the bounding box of the given geometry.
        # Case 5 (Side 1): r.minx >= minx and r.minx <= maxx and r.maxy >= maxy and r.miny <= miny
        #   This indicates that the left-bottom corner is below the bounding box, and the right-top corner is above the bounding box, so the candidate geometry must intersect the bounding box.
        # Case 6 (Side 2): r.maxx >= minx and r.maxx <= maxx and r.maxy >= maxy and r.miny <= miny
        #   This indicates that the right-top corner is above the bounding box, and the left-bottom corner is below the bounding box, so the candidate geometry must intersect the bounding box.
        # Case 7 (Side 3): r.minx >= minx and r.minx <= maxx and r.maxy >= maxy and r.miny <= miny
        #   This indicates that the left-top corner is above the bounding box, and the right-bottom corner is below the bounding box, so the candidate geometry must intersect the bounding box.
        # Case 8 (Side 4): r.maxx >= minx and r.maxx <= maxx and r.maxy >= maxy and r.miny <= miny
        #   This indicates that the right-bottom corner is below the bounding box, and the left-top corner is above the bounding box, so the candidate geometry must intersect the bounding box.
        # Enclosure should not be possible
        sql = f"""SELECT DISTINCT d.divide_id, d.geom
                FROM divides d
                JOIN rtree_divides_geom r ON d.fid = r.id
                WHERE d.divide_id != '{catid}' AND (
                    (r.minx BETWEEN {minx} AND {maxx} AND r.miny BETWEEN {miny} AND {maxy}) OR
                    (r.maxx BETWEEN {minx} AND {maxx} AND r.maxy BETWEEN {miny} AND {maxy}) OR
                    (r.minx BETWEEN {minx} AND {maxx} AND r.maxy BETWEEN {miny} AND {maxy}) OR
                    (r.maxx BETWEEN {minx} AND {maxx} AND r.miny BETWEEN {miny} AND {maxy}) OR
                    (r.minx >= {minx} AND r.minx <= {maxx} AND r.maxy >= {maxy} AND r.miny <= {miny}) OR
                    (r.maxx >= {minx} AND r.maxx <= {maxx} AND r.maxy >= {maxy} AND r.miny <= {miny}) OR
                    (r.minx >= {minx} AND r.minx <= {maxx} AND r.maxy >= {maxy} AND r.miny <= {miny}) OR
                    (r.maxx >= {minx} AND r.maxx <= {maxx} AND r.maxy >= {maxy} AND r.miny <= {miny})
                )"""
        result = cursor.execute(sql).fetchall()
        candidates = [row[0] for row in result]
        # print(f"Found {len(candidates)} candidate geometries that may share a border with catid {catid}.")
        # if 0 < len(candidates) < 10:
        #     print(f"Candidates: {candidates}")

    return candidates

def check_geoms_border(geom0: BaseGeometry, geom1: BaseGeometry) -> bool:
    """
    Check if two geometries share a border.

    Args:
        geom0 (BaseGeometry): First geometry.
        geom1 (BaseGeometry): Second geometry.
    
    Returns:
        bool: True if they share a border, False otherwise.
    """
    return geom0.touches(geom1)

def get_geom_points(geom: BaseGeometry) -> List[Point]:
    """
    Get all points from a geometry.

    Args:
        geom (BaseGeometry): Input geometry.
        
    Returns:
        List[Point]: List of points in the geometry.
    """
    points = []
    if isinstance(geom, Polygon):
        points.extend([Point(coord) for coord in geom.exterior.coords])
        for interior in geom.interiors:
            points.extend([Point(coord) for coord in interior.coords])
    elif isinstance(geom, LineString):
        points.extend([Point(coord) for coord in geom.coords])
    elif isinstance(geom, Point):
        points.append(geom)
    else:
        raise NotImplementedError(f"Geometry type {type(geom)} not supported.")
    return points

def get_geoms_border(geom0: BaseGeometry, geom1: BaseGeometry) -> List[Point]|None:
    """
    Get the shared border geometry between two geometries.

    Args:
        geom0 (BaseGeometry): First geometry.
        geom1 (BaseGeometry): Second geometry.
    
    Returns:
        List[Point] or None: List of shared border points if they share a border, None otherwise.
    """
    shared_points = []
    allpoints0 = get_geom_points(geom0)
    allpoints1 = get_geom_points(geom1)
    for point0 in allpoints0:
        for point1 in allpoints1:
            if point0.equals(point1):
                shared_points.append(point0)
    if shared_points:
        return shared_points
    return None

def compute_geom_border(arg_tuple: tuple[str, str, BaseGeometry, BaseGeometry]) -> tuple[tuple[str, str], Optional[list[Point]]]:
    """
    Compute the shared border for a given pair of catids and their geometries.

    Args:
        arg_tuple (tuple): Tuple containing (catid0, catid1, geom0, geom1).
        
    Returns:
        tuple: Tuple containing (border_id, shared_border_geom) where border_id is a tuple of catids and shared_border_geom is the list of shared border points or None.
    """
    catid0, catid1, geom0, geom1 = arg_tuple
    border_id: tuple[str, str] = tuple(sorted((catid0, catid1)))
    shared_border_geom = get_geoms_border(geom0, geom1)
    return border_id, shared_border_geom

if __name__ == "__main__" and len([3]) == 0:
    # Example usage
    catid_list = get_catid_list()
    test_catid_count = 1250 * 2
    test_catid_count = len(catid_list)  # Use all catids for testing
    # Original estimated time for all catids: 2522033.48 seconds (29.2 days) at current rate of 0.13 geometries/second.
    catids_truncated = catid_list[:test_catid_count]
    # choose a random sample of catids for testing
    # import random
    # random.seed(42)  # For reproducibility
    # catids_truncated = random.sample(catid_list, min(test_catid_count, len(catid_list)))
    print(f"Original catid list length: {len(catid_list)}. Truncated to {len(catids_truncated)} for testing.")
    geoms = get_geoms_for_catids(catids_truncated)
    borders: dict[tuple[str, str], Any] = {}
    border_exists: dict[tuple[str, str], bool] = {}
    border_exists_done: set[str] = set()  # To keep track of already checked catids
    skip_pairs: set[tuple[str, str]] = set()  # To keep track of already checked pairs
    # for catid, geom in geoms.items():
    
    # use_sqlite_method = True
    # # Processed 2500 geometries in 164.54 seconds.
    # # Total shared borders found: 5480
    # # use_sqlite_method = False
    # # Processed 2500 geometries in 190.34 seconds.
    # # Total shared borders found: 5480
    
    def choose_exists_cache_files(catid_list: list[str], geoms: dict[str, BaseGeometry]) -> tuple[Path, Path]:
        """
        Choose the appropriate cache file paths for shared border existence checks and already checked catids.

        Args:
            catid_list (List[str]): List of catids.
            geoms (Dict[str, BaseGeometry]): Dictionary mapping catid to geometry.
        
        Returns:
            Tuple[Path, Path]: Tuple containing the existence cache file path and the done cache file path.
        """
        suffix = "full" if len(catid_list)==len(geoms) else f"truncated_{len(catid_list)}"
        exists_cache_file = Path(f".dist/shared_borders_exists_cache_{suffix}.pkl")
        exists_done_cache_file = Path(f".dist/shared_borders_exists_done_cache_{suffix}.pkl")
        return exists_cache_file, exists_done_cache_file
    
    def load_exists_caches(border_exists: dict[tuple[str, str], bool], border_exists_done: set[str], exists_cache_file: Path, exists_done_cache_file: Path) -> tuple[dict[tuple[str, str], bool], set[str]]:
        """
        Load the shared border existence checks and already checked catids from cache files.
        
        Args:
            border_exists (dict): Dictionary to store shared border existence checks.
            border_exists_done (set): Set to store already checked catids.
            exists_cache_file (Path): Path to the existence cache file.
            exists_done_cache_file (Path): Path to the done cache file.
            
        Returns:
            Tuple[dict, set]: Tuple containing the loaded shared border existence checks and already checked catids.
        """
        try:
            with open(exists_cache_file, "rb") as f:
                border_exists = pickle.load(f)
            print(f"Loaded {len(border_exists)} shared border existence checks from cache file {exists_cache_file}.")
        except FileNotFoundError:
            print(f"Cache file {exists_cache_file} not found. Computing shared border existence checks from scratch.")
        try:
            with open(exists_done_cache_file, "rb") as f:
                border_exists_done = pickle.load(f)
            print(f"Loaded {len(border_exists_done)} already checked catids from cache file {exists_done_cache_file}.")
        except FileNotFoundError:
            print(f"Cache file {exists_done_cache_file} not found. Computing already checked catids from scratch.")
        return border_exists, border_exists_done
    
    def save_exists_caches(border_exists: dict[tuple[str, str], bool], border_exists_done: set[str], exists_cache_file: Path, exists_done_cache_file: Path) -> None:
        """
        Save the shared border existence checks and already checked catids to cache files.
        
        Args:
            border_exists (dict): Dictionary containing shared border existence checks.
            border_exists_done (set): Set containing already checked catids.
            exists_cache_file (Path): Path to the existence cache file.
            exists_done_cache_file (Path): Path to the done cache file.
        """
        exists_cache_file.parent.mkdir(parents=True, exist_ok=True)
        exists_done_cache_file.parent.mkdir(parents=True, exist_ok=True)
        with open(exists_cache_file, "wb") as f:
            pickle.dump(border_exists, f)
        print(f"Saved {len(border_exists)} shared border existence checks to cache file {exists_cache_file}.")
        with open(exists_done_cache_file, "wb") as f:
            pickle.dump(border_exists_done, f)
        print(f"Saved {len(border_exists_done)} already checked catids to cache file {exists_done_cache_file}.")
    
    use_exists_cache = True
    if use_exists_cache:
        exists_cache_file, exists_done_cache_file = choose_exists_cache_files(catid_list, geoms)
        border_exists, border_exists_done = load_exists_caches(border_exists, border_exists_done, exists_cache_file, exists_done_cache_file)
    
    geom_count = len(geoms)
    log_freq = 5  # Log every 5 seconds
    save_freq = 60  # Save every 60 seconds
    t0 = perf_counter()
    last_log_time = t0
    last_log_amount = 0
    last_save_time = t0
    try:
        for i, (catid, geom) in enumerate(geoms.items()):
            if catid in border_exists_done:
                continue  # Skip already checked catids
            # Use the SQLite method to find adjacency candidates
            candidates = get_adjacency_candidates_for_catid(catid, geom)
            candidates = [other_catid for other_catid in candidates if other_catid in geoms]  # Filter candidates to only those we have geometries for
            for other_catid in candidates:
                if catid != other_catid:
                    border_id: tuple[str, str] = tuple(sorted((catid, other_catid)))
                    if border_id not in border_exists and border_id not in skip_pairs:
                        other_geom = geoms[other_catid]
                        if check_geoms_border(geom, other_geom):
                            # shared_border_geom = get_geoms_border(geom, other_geom)
                            # if shared_border_geom:
                            #     borders[border_id] = shared_border_geom
                            border_exists[border_id] = True
                    skip_pairs.add(border_id)  # Mark this pair as checked
                t1 = perf_counter()
                if t1 - last_log_time > log_freq:
                    print(f"Processed {i+1}/{geom_count} geometries at {t1 - t0:.2f} seconds. Found {len(border_exists)} shared borders so far.")
                    # current_rate = (i + 1) / (t1 - t0)  # Geometries per second
                    current_amount = (i + 1)
                    amount_delta = current_amount - last_log_amount
                    time_delta = t1 - last_log_time
                    current_rate = amount_delta / time_delta if time_delta > 0 else 0
                    total_rate = current_amount / (t1 - t0) if (t1 - t0) > 0 else 0
                    estimated_total_time = geom_count / current_rate
                    estimated_time_remaining = (geom_count - (i + 1)) / current_rate
                    estimated_total_time_adjusted = t1 - t0 + estimated_time_remaining
                    firstline = f"  Estimated time remaining: {estimated_time_remaining:.2f} seconds at current rate of {current_rate:.2f} geometries/second and total rate of {total_rate:.2f} geometries/second."
                    secondline = f"  Estimated total time for processing all geometries: {estimated_total_time_adjusted:.2f} seconds."
                    if estimated_total_time_adjusted != estimated_total_time: 
                        secondline += f" Original estimate based on current rate: {estimated_total_time:.2f} seconds."
                    # print(f"{firstline}\n{secondline}")
                    print(f"{secondline}\n{firstline}")
                    last_log_time = t1
                    last_log_amount = current_amount
                t1 = perf_counter()
                if t1 - last_save_time > save_freq and use_exists_cache:
                    # with open(exists_cache_file, "wb") as f:
                    #     pickle.dump(border_exists, f)
                    save_exists_caches(border_exists, border_exists_done, exists_cache_file, exists_done_cache_file)
                    # print(f"Saved {len(border_exists)} shared border existence checks to cache file {exists_cache_file}.")
                    last_save_time = t1
            border_exists_done.add(catid)  # Mark this catid as done
    except KeyboardInterrupt:
        print("Processing interrupted by user.")
        if use_exists_cache:
            # with open(exists_cache_file, "wb") as f:
            #     pickle.dump(border_exists, f)
            save_exists_caches(border_exists, border_exists_done, exists_cache_file, exists_done_cache_file)
            # print(f"Saved {len(border_exists)} shared border existence checks to cache file {exists_cache_file} before exiting.")
        sys.exit(1)
    
    if use_exists_cache:
        save_exists_caches(border_exists, border_exists_done, exists_cache_file, exists_done_cache_file)
    
    t2 = perf_counter()
    print(f"Processed {len(geoms)} geometries in {t2 - t0:.2f} seconds.")
    border_exists_count = len(border_exists)
    print(f"Total shared borders found: {border_exists_count}")
    
    def choose_border_cache_files(catid_list: list[str], geoms: dict[str, BaseGeometry]) -> tuple[Path, Path]:
        """
        Choose the appropriate cache file paths for shared borders and cache timer.

        Args:
            catid_list (List[str]): List of catids.
            geoms (Dict[str, BaseGeometry]): Dictionary mapping catid to geometry.

        Returns:
            Tuple[Path, Path]: Tuple containing the shared borders cache file path and the cache timer file path.
        """
        suffix = "full" if len(catid_list)==len(geoms) else f"truncated_{len(catid_list)}"
        cache_file = Path(f".dist/shared_borders_cache_{suffix}.pkl")
        cache_timer_file = cache_file.parent / f"{cache_file.stem}_timer.txt"
        return cache_file, cache_timer_file
    
    def load_border_cache(borders: dict[tuple[str, str], Any], cache_file: Path, cache_timer_file: Path) -> tuple[dict[tuple[str, str], Any], float]:
        """
        Load the shared borders from cache file.

        Args:
            borders (dict): Dictionary to store shared borders.
            cache_file (Path): Path to the shared borders cache file.
            cache_timer_file (Path): Path to the cache timer file.
            
        Returns:
            Tuple[dict, float]: Tuple containing the loaded shared borders and the cache time.
        """
        cache_time = 0.0
        try:
            print(f"Loading shared borders from cache file {cache_file}...")
            with open(cache_file, "rb") as f:
                borders = pickle.load(f)
            loaded_border_count = len(borders)
            print(f"Loaded {loaded_border_count} shared borders from cache file {cache_file}.")
            with open(cache_timer_file, "r") as f:
                cache_time = float(f.read().strip())
            print(f"Cache file {cache_file} was last updated at {cache_time:.2f} seconds of processing time.")
        except FileNotFoundError:
            print(f"Cache file {cache_file} not found. Computing shared borders from scratch.")
        except EOFError:
            # Empty or corrupted cache file
            if cache_file.exists():
                size = cache_file.stat().st_size
                if size == 0:
                    print(f"Cache file {cache_file} is empty. Computing shared borders from scratch.")
                else:
                    print(f"Cache file {cache_file} is corrupted. Computing shared borders from scratch.")
        return borders, cache_time
    
    def save_border_cache(borders: dict[tuple[str, str], Any], cache_file: Path, cache_timer_file: Path, cache_time: float) -> None:
        """
        Save the shared borders to cache file.

        Args:
            borders (dict): Dictionary containing shared borders.
            cache_file (Path): Path to the shared borders cache file.
            cache_timer_file (Path): Path to the cache timer file.
            cache_time (float): Time spent processing before saving to cache.
        """
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        cache_timer_file.parent.mkdir(parents=True, exist_ok=True)
        print(f"Saving {len(borders)} shared borders to cache file {cache_file}, do not interrupt this process...")
        ts0 = perf_counter()
        with open(cache_file, "wb") as f:
            pickle.dump(borders, f)
        with open(cache_timer_file, "w") as f:
            f.write(f"{cache_time:.2f}")
        ts1 = perf_counter()
        print(f"Saved {len(borders)} shared borders to cache file {cache_file} in {ts1 - ts0:.2f} seconds.")
    
    # Now that we have the border_exists dictionary, we can create the borders dictionary with the actual shared geometries
    use_cache = True
    if use_cache:
        cache_file, cache_timer_file = choose_border_cache_files(catid_list, geoms)
        borders, cache_time = load_border_cache(borders, cache_file, cache_timer_file)
    
    t3 = perf_counter()
    log_freq = 5  # Log every 5 seconds
    # save_freq = 60  # Save every 60 seconds
    save_freq = 180
    last_log_time = t3
    last_log_amount = len(borders)
    last_save_time = t3
    try:
        for border_id in border_exists:
            if border_id in borders:
                continue  # Already computed and cached
            catid0, catid1 = border_id
            geom0 = geoms[catid0]
            geom1 = geoms[catid1]
            shared_border_geom = get_geoms_border(geom0, geom1)
            if shared_border_geom:
                borders[border_id] = shared_border_geom
            t_now = perf_counter()
            if t_now - last_log_time > log_freq:
                elapsed_time = t_now - t3
                if use_cache:
                    elapsed_time += cache_time
                found_ratio = len(borders) / border_exists_count if border_exists_count > 0 else 0
                print(f"Processed {len(borders)}/{border_exists_count} ({found_ratio:.2%}) shared borders at {elapsed_time:.2f} seconds.")
                # current_rate = len(borders) / elapsed_time  # Borders per second
                current_amount = len(borders)
                amount_delta = current_amount - last_log_amount
                time_delta = t_now - last_log_time
                current_rate = amount_delta / time_delta if time_delta > 0 else 0 # Borders per second since last log
                total_rate = current_amount / elapsed_time if elapsed_time > 0 else 0 # Total borders per second since start
                estimated_total_time = border_exists_count / current_rate
                estimated_time_remaining = (border_exists_count - len(borders)) / current_rate
                estimated_total_time_adjusted = elapsed_time + estimated_time_remaining
                firstline = f"  Estimated time remaining: {estimated_time_remaining:.2f} seconds at current rate of {current_rate:.2f} borders/second and total rate of {total_rate:.2f} borders/second."
                secondline = f"  Estimated total time for processing all borders: {estimated_total_time_adjusted:.2f} seconds."
                if estimated_total_time_adjusted != estimated_total_time: 
                    secondline += f" Original estimate based on current rate: {estimated_total_time:.2f} seconds."
                # print(f"{firstline}\n{secondline}")
                print(f"{secondline}\n{firstline}")
                last_log_time = t_now
                last_log_amount = current_amount
            t_now = perf_counter()
            if t_now - last_save_time > save_freq and use_cache:
                cache_time += t_now - last_save_time
                # with open(cache_file, "wb") as f:
                #     pickle.dump(borders, f)
                # with open(cache_timer_file, "w") as f:
                #     f.write(f"{cache_time:.2f}")
                # print(f"Saved {len(borders)} shared borders to cache file {cache_file}.")
                save_border_cache(borders, cache_file, cache_timer_file, cache_time)
                last_save_time = t_now
    except KeyboardInterrupt:
        print("Processing interrupted by user.")
        if use_cache:
            cache_time += perf_counter() - last_save_time
            # with open(cache_file, "wb") as f:
            #     pickle.dump(borders, f)
            # with open(cache_timer_file, "w") as f:
            #     f.write(f"{cache_time:.2f}")
            save_border_cache(borders, cache_file, cache_timer_file, cache_time)
            # print(f"Saved {len(borders)} shared borders to cache file {cache_file} before exiting.")
        sys.exit(1)
    
    if use_cache:
        cache_time += perf_counter() - last_save_time
        # with open(cache_file, "wb") as f:
        #     pickle.dump(borders, f)
        # with open(cache_timer_file, "w") as f:
        #     f.write(f"{cache_time:.2f}")
        save_border_cache(borders, cache_file, cache_timer_file, cache_time)
        # print(f"Saved {len(borders)} shared borders to cache file {cache_file}.")
    
    t4 = perf_counter()
    full_time = t4 - t0
    if use_cache:
        curr_partial_time = full_time
        prev_partial_time = cache_time - curr_partial_time
        full_time = cache_time
    print(f"Processed {len(borders)} shared borders in {full_time:.2f} seconds.")
    if use_cache:
        prev_partial_ratio = prev_partial_time / full_time if full_time > 0 else 0
        curr_partial_ratio = curr_partial_time / full_time if full_time > 0 else 0
        print(f"  Previous partial time: {prev_partial_time:.2f} seconds ({prev_partial_ratio:.2%} of total time).")
        print(f"  Current partial time: {curr_partial_time:.2f} seconds ({curr_partial_ratio:.2%} of total time).")
            
    def get_shared_borders(catid_list: List[str]) -> Dict[Tuple[str, str], List[Point]]:
        """
        Get shared borders between geometries of a list of catids.

        Args:
            catid_list (List[str]): List of catids.
        
        Returns:
            Dict[Tuple[str, str], List[Point]]: Dictionary mapping pairs of catids to their shared border points.
        """
        geoms = get_geoms_for_catids(catid_list)
        borders: Dict[Tuple[str, str], List[Point]] = {}
        for catid, geom in geoms.items():
            for other_catid, other_geom in geoms.items():
                if catid != other_catid:
                    border_id: Tuple[str, str] = tuple(sorted((catid, other_catid)))
                    if border_id not in borders:
                        if check_geoms_border(geom, other_geom):
                            shared_border_geom = get_geoms_border(geom, other_geom)
                            if shared_border_geom:
                                borders[border_id] = shared_border_geom
        return borders
    
    def validate_border_info(catid0: str, catid1: str, points0: List[Point], points1: List[Point], shared_geom: List[Point]) -> None:
        """
        Validate shared border information between two geometries.

        Args:
            catid0 (str): First catid.
            catid1 (str): Second catid.
            points0 (List[Point]): Points of the first geometry.
            points1 (List[Point]): Points of the second geometry.
            shared_geom (List[Point]): Shared border points.
        
        Raises:
            AssertionError: If any validation check fails.
        """
        assert len(points0) > 0, f"Geometry for {catid0} has no points despite allegedly sharing a border with {catid1}."
        assert len(points1) > 0, f"Geometry for {catid1} has no points despite allegedly sharing a border with {catid0}."
        assert len(shared_geom) <= min(len(points0), len(points1)), f"Border geometry has more points than a parent geometry: {len(shared_geom)} > {min(len(points0), len(points1))}"
        
    def print_border_info(catid0: str, catid1: str, shared_geom: List[Point], geoms: Dict[str, BaseGeometry], indent: int = 2) -> None:
        """
        Print information about shared borders.

        Args:
            catid0 (str): First catid.
            catid1 (str): Second catid.
            shared_geom (List[Point]): List of shared border points.
            geoms (Dict[str, BaseGeometry]): Dictionary mapping catids to geometries.
            indent (int): Indentation level for printing.
        """
        geom0 = geoms[catid0]
        geom1 = geoms[catid1]
        points0 = get_geom_points(geom0)
        points1 = get_geom_points(geom1)
        validate_border_info(catid0, catid1, points0, points1, shared_geom)
        print(f"{' ' * indent}Shared border between {catid0} and {catid1}.")
        print(f"{' ' * indent} Border has {len(shared_geom)} points.")
        fraction0 = len(shared_geom) / len(points0)
        fraction1 = len(shared_geom) / len(points1)
        print(f"{' ' * indent} Fraction of {catid0} points on border: {len(shared_geom)}/{len(points0)} = {fraction0:.2%}")
        print(f"{' ' * indent} Fraction of {catid1} points on border: {len(shared_geom)}/{len(points1)} = {fraction1:.2%}")
        
    def show_shared_borders(borders: Dict[Tuple[str, str], List[Point]], geoms: Dict[str, BaseGeometry], max_display: int = 10) -> None:
        """
        Show shared border information for a given set of borders.

        Args:
            borders (Dict[Tuple[str, str], List[Point]]): Dictionary mapping pairs of catids to their shared border points.
            geoms (Dict[str, BaseGeometry]): Dictionary mapping catids to geometries.
            max_display (int): Maximum number of borders to display.
        """
        print(f"Total shared borders found: {len(borders)}")
        if len(borders) > 0:
            # borders_truncated = {k: v for k, v in list(borders.items())[:max_display]}  # Just take the first few for testing
            if len(borders) > max_display:
                # Truncate to the max_display largest shared borders by number of points
                borders_truncated = dict(sorted(borders.items(), key=lambda item: len(item[1]), reverse=True)[:max_display])
            else:
                borders_truncated = borders
            for border_id, shared_geom in borders_truncated.items():
                catid0, catid1 = border_id
                print_border_info(catid0, catid1, shared_geom, geoms)
    
    test_catid_count = 250
    test_catid_list = catid_list[:test_catid_count]  # Just take the first few for testing
    # test_shared_borders = get_shared_borders(test_catid_list)
    # show_shared_borders(test_shared_borders, get_geoms_for_catids(test_catid_list), max_display=5)
    
    

class BorderContext:
    """
    Context storage/class for managing the state of shared border computations, including geometries, borders, and caching.
    """
    def __init__(self, catid_list: List[str]):
        self.catid_list: list[str] = catid_list
        self.is_full_list: bool = len(catid_list) == len(get_catid_list())
        self.geoms: dict[str, BaseGeometry] = get_geoms_for_catids(catid_list)
        self.borders: dict[tuple[str, str], list[Point]] = {}
        self.border_exists: dict[tuple[str, str], bool] = {}
        self.border_exists_done: set[str] = set()
        self.skip_pairs: set[tuple[str, str]] = set()
        self.cache_identifier: str = "full" if self.is_full_list else f"truncated_{len(catid_list)}"
        self.subdir: Path = Path(f".dist/shared_borders_{self.cache_identifier}/")
        self.exists_cache_file: Path = self.subdir / "shared_borders_exists_cache.pkl"
        self.exists_done_cache_file: Path = self.subdir / "shared_borders_exists_done_cache.pkl"
        self.borders_cache_file: Path = self.subdir / "shared_borders_cache.pkl"
        self.borders_cache_timer_file: Path = self.subdir / "shared_borders_cache_timer.txt"
        self.use_exists_cache: bool = True
        self.use_borders_cache: bool = True
        self.cache_time: float = 0.0  # Time spent processing before saving to cache
        self.do_backups: bool = True  # Whether to create backup copies of cache files before overwriting
        
        self.setup_cache_files()
        
    @classmethod
    def full_list(cls) -> 'BorderContext':
        """
        Create a BorderContext instance for the full list of catids.

        Returns:
            BorderContext: Instance of BorderContext with the full list of catids.
        """
        return cls(get_catid_list())
    
    @classmethod
    def truncated_list(cls, count: int, sampling: Optional[int]) -> 'BorderContext':
        """
        Create a BorderContext instance for a truncated list of catids.

        Args:
            count (int): Number of catids to include in the truncated list.
            sampling (Optional[int]): Sorting seed for the catid list. If None, no sorting is applied.
            
        Returns:
            BorderContext: Instance of BorderContext with the truncated list of catids.
        """
        catid_list = get_catid_list()
        if sampling is not None:
            random.seed(sampling)
            catid_list = random.sample(catid_list, min(count, len(catid_list)))
        else:
            catid_list = catid_list[:count]
        return cls(catid_list)
    
    def disable_caching(self) -> None:
        """
        Disable caching for both existence checks and shared borders.
        """
        self.use_exists_cache = False
        self.use_borders_cache = False
        
    def enable_caching(self) -> None:
        """
        Enable caching for both existence checks and shared borders.
        """
        self.use_exists_cache = True
        self.use_borders_cache = True
        
    def setup_cache_files(self) -> None:
        """
        Ensure that the cache directory exists and set up the cache file paths.
        """
        self.subdir.mkdir(parents=True, exist_ok=True)
        
    def backup_of(self, file_path: Path) -> Path:
        return file_path.with_suffix(file_path.suffix + ".bak")
        
    def try_save_file(self, file_path: Path, data: Any) -> bool:
        """
        Attempt to save data to a file, handling exceptions.

        Args:
            file_path (Path): Path to the file where data will be saved.
            data (Any): Data to be saved.
            
        Returns:
            bool: True if the save was successful, False otherwise.
        """
        if self.do_backups and file_path.exists():
            backup_path = self.backup_of(file_path)
            try:
                shutil.copy(file_path, backup_path)
            except Exception as e:
                print(f"Failed to create backup of {file_path}: {e}")
                return False
        try:
            if file_path.suffix == ".pkl":
                with open(file_path, "wb") as f:
                    pickle.dump(data, f)
            elif file_path.suffix == ".txt":
                with open(file_path, "w") as f:
                    f.write(str(data))
            else:
                raise ValueError(f"Unsupported file extension for {file_path}.")
            return True
        except Exception as e:
            print(f"Failed to save data to {file_path}: {e}")
            return False
        
    def load_exists_caches(self) -> None:
        """
        Load the shared border existence checks and already checked catids from cache files.
        """
        if self.use_exists_cache:
            try:
                with open(self.exists_cache_file, "rb") as f:
                    self.border_exists = pickle.load(f)
                print(f"Loaded {len(self.border_exists)} shared border existence checks from cache file {self.exists_cache_file}.")
            except FileNotFoundError:
                print(f"Cache file {self.exists_cache_file} not found. Computing shared border existence checks from scratch.")
            try:
                with open(self.exists_done_cache_file, "rb") as f:
                    self.border_exists_done = pickle.load(f)
                print(f"Loaded {len(self.border_exists_done)} already checked catids from cache file {self.exists_done_cache_file}.")
            except FileNotFoundError:
                print(f"Cache file {self.exists_done_cache_file} not found. Computing already checked catids from scratch.")
                
    def save_exists_caches(self) -> None:
        """
        Save the shared border existence checks and already checked catids to cache files.
        """
        if self.use_exists_cache:
            res = self.try_save_file(self.exists_cache_file, self.border_exists)
            if res:
                print(f"Saved {len(self.border_exists)} shared border existence checks to cache file {self.exists_cache_file}.")
            else:
                raise RuntimeError(f"Failed to save shared border existence checks to cache file {self.exists_cache_file}.")
            res = self.try_save_file(self.exists_done_cache_file, self.border_exists_done)
            if res:
                print(f"Saved {len(self.border_exists_done)} already checked catids to cache file {self.exists_done_cache_file}.")
            else:
                raise RuntimeError(f"Failed to save already checked catids to cache file {self.exists_done_cache_file}.")
            
    def load_borders_cache(self) -> None:
        """
        Load the shared borders from cache file.
        """
        if self.use_borders_cache:
            try:
                print(f"Loading shared borders from cache file {self.borders_cache_file}...")
                with open(self.borders_cache_file, "rb") as f:
                    self.borders = pickle.load(f)
                loaded_border_count = len(self.borders)
                print(f"Loaded {loaded_border_count} shared borders from cache file {self.borders_cache_file}.")
                with open(self.borders_cache_timer_file, "r") as f:
                    self.cache_time = float(f.read().strip())
                print(f"Cache file {self.borders_cache_file} was last updated at {self.cache_time:.2f} seconds of processing time.")
            except FileNotFoundError:
                print(f"Cache file {self.borders_cache_file} not found. Computing shared borders from scratch.")
            except EOFError:
                # Empty or corrupted cache file
                if self.borders_cache_file.exists():
                    if not self.backup_of(self.borders_cache_file).exists():
                        size = self.borders_cache_file.stat().st_size
                        if size == 0:
                            print(f"Cache file {self.borders_cache_file} is empty. Computing shared borders from scratch.")
                        else:
                            print(f"Cache file {self.borders_cache_file} is corrupted. Computing shared borders from scratch.")
                    else:
                        print(f"Cache file {self.borders_cache_file} is corrupted, but a backup exists. Restoring from backup.")
                        try:
                            with open(self.backup_of(self.borders_cache_file), "rb") as f:
                                self.borders = pickle.load(f)
                            print(f"Restored {len(self.borders)} shared borders from backup cache file {self.backup_of(self.borders_cache_file)}.")
                        except Exception as e:
                            print(f"Failed to restore from backup cache file {self.backup_of(self.borders_cache_file)}: {e}. Computing shared borders from scratch.")
                        try:
                            with open(self.backup_of(self.borders_cache_timer_file), "r") as f:
                                self.cache_time = float(f.read().strip())
                            print(f"Restored cache time from backup cache timer file {self.backup_of(self.borders_cache_timer_file)}.")
                        except Exception as e:
                            print(f"Failed to restore cache time from backup cache timer file {self.backup_of(self.borders_cache_timer_file)}: {e}. Setting cache time to 0.")
                            self.cache_time = 0.0
    
    def save_borders_cache(self) -> None:
        """
        Save the shared borders to cache file.
        """
        if self.use_borders_cache:
            res = self.try_save_file(self.borders_cache_file, self.borders)
            if res:
                print(f"Saved {len(self.borders)} shared borders to cache file {self.borders_cache_file}.")
            else:
                raise RuntimeError(f"Failed to save shared borders to cache file {self.borders_cache_file}.")
            res = self.try_save_file(self.borders_cache_timer_file, self.cache_time)
            if res:
                print(f"Saved cache time {self.cache_time:.2f} seconds to cache timer file {self.borders_cache_timer_file}.")
            else:
                raise RuntimeError(f"Failed to save cache time to cache timer file {self.borders_cache_timer_file}.")
        
    def compute_border_exists(self) -> None:
        """
        Compute the shared border existence checks for the geometries in the context.
        """
        t0 = perf_counter()
        geom_count = len(self.geoms)
        log_freq = 5  # Log every 5 seconds
        save_freq = 60  # Save every 60 seconds
        last_log_time = t0
        last_log_amount = 0
        last_save_time = t0
        
        try:
            for i, (catid, geom) in enumerate(self.geoms.items()):
                if catid in self.border_exists_done:
                    continue  # Skip already checked catids
                candidates = get_adjacency_candidates_for_catid(catid, geom)
                candidates = [other_catid for other_catid in candidates if other_catid in self.geoms]  # Filter candidates to only those we have geometries for
                for other_catid in candidates:
                    if catid != other_catid:
                        border_id: tuple[str, str] = tuple(sorted((catid, other_catid)))
                        if border_id not in self.border_exists and border_id not in self.skip_pairs:
                            other_geom = self.geoms[other_catid]
                            if check_geoms_border(geom, other_geom):
                                self.border_exists[border_id] = True
                        self.skip_pairs.add(border_id)  # Mark this pair as checked
                    t1 = perf_counter()
                    if t1 - last_log_time > log_freq:
                        print(f"Processed {i+1}/{geom_count} geometries at {t1 - t0:.2f} seconds. Found {len(self.border_exists)} shared borders so far.")
                        current_amount = (i + 1)
                        amount_delta = current_amount - last_log_amount
                        time_delta = t1 - last_log_time
                        current_rate = amount_delta / time_delta if time_delta > 0 else 0
                        total_rate = current_amount / (t1 - t0) if (t1 - t0) > 0 else 0
                        estimated_total_time = geom_count / current_rate
                        estimated_time_remaining = (geom_count - (i + 1)) / current_rate
                        estimated_total_time_adjusted = t1 - t0 + estimated_time_remaining
                        firstline = f"  Estimated time remaining: {estimated_time_remaining:.2f} seconds at current rate of {current_rate:.2f} geometries/second and total rate of {total_rate:.2f} geometries/second."
                        secondline = f"  Estimated total time for processing all geometries: {estimated_total_time_adjusted:.2f} seconds."
                        if estimated_total_time_adjusted != estimated_total_time: 
                            secondline += f" Original estimate based on current rate: {estimated_total_time:.2f} seconds."
                        print(f"{secondline}\n{firstline}")
                        last_log_time = t1
                        last_log_amount = current_amount
                    t1 = perf_counter()
                    if t1 - last_save_time > save_freq and self.use_exists_cache:
                        self.save_exists_caches()
                        last_save_time = t1
                    
                self.border_exists_done.add(catid)  # Mark this catid as done
        except KeyboardInterrupt as e:
            print("Processing interrupted by user.")
            if self.use_exists_cache:
                self.save_exists_caches()
            raise e
        if self.use_exists_cache:
            self.save_exists_caches()
        
    def compute_borders(self) -> None:
        """
        Compute the shared borders for the geometries in the context.
        """
        t3 = perf_counter()
        log_freq = 5  # Log every 5 seconds
        save_freq = 180  # Save every 180 seconds
        last_log_time = t3
        last_log_amount = len(self.borders)
        last_save_time = t3
        
        try:
            for border_id in self.border_exists:
                if border_id in self.borders:
                    continue  # Already computed and cached
                catid0, catid1 = border_id
                geom0 = self.geoms[catid0]
                geom1 = self.geoms[catid1]
                shared_border_geom = get_geoms_border(geom0, geom1)
                if shared_border_geom:
                    self.borders[border_id] = shared_border_geom
                t_now = perf_counter()
                if t_now - last_log_time > log_freq:
                    elapsed_time = t_now - t3 + self.cache_time
                    found_ratio = len(self.borders) / len(self.border_exists) if len(self.border_exists) > 0 else 0
                    print(f"Processed {len(self.borders)}/{len(self.border_exists)} ({found_ratio:.2%}) shared borders at {elapsed_time:.2f} seconds.")
                    current_amount = len(self.borders)
                    amount_delta = current_amount - last_log_amount
                    time_delta = t_now - last_log_time
                    current_rate = amount_delta / time_delta if time_delta > 0 else 0 # Borders per second since last log
                    total_rate = current_amount / elapsed_time if elapsed_time > 0 else 0 # Total borders per second since start
                    estimated_total_time = len(self.border_exists) / current_rate
                    estimated_time_remaining = (len(self.border_exists) - len(self.borders)) / current_rate
                    estimated_total_time_adjusted = elapsed_time + estimated_time_remaining
                    firstline = f"  Estimated time remaining: {estimated_time_remaining:.2f} seconds at current rate of {current_rate:.2f} borders/second and total rate of {total_rate:.2f} borders/second."
                    secondline = f"  Estimated total time for processing all borders: {estimated_total_time_adjusted:.2f} seconds."
                    if estimated_total_time_adjusted != estimated_total_time: 
                        secondline += f" Original estimate based on current rate: {estimated_total_time:.2f} seconds."
                    print(f"{secondline}\n{firstline}")
                    last_log_time = t_now
                    last_log_amount = current_amount
                t_now = perf_counter()
                if t_now - last_save_time > save_freq and self.use_borders_cache:
                    self.cache_time += t_now - last_save_time
                    self.save_borders_cache()
                    last_save_time = t_now
        except KeyboardInterrupt as e:
            print("Processing interrupted by user.")
            if self.use_borders_cache:
                self.cache_time += perf_counter() - last_save_time
                self.save_borders_cache()
            raise e
        if self.use_borders_cache:
            self.cache_time += perf_counter() - last_save_time
            self.save_borders_cache()
        print(f"Completed computation of shared borders. Total borders found: {len(self.borders)}.")
        print(f"Total time for computation of shared borders: {perf_counter() - t3:.2f} seconds.")
            
    def compute_borders_status_update(self, current_amount: int, total_amount: int, last_log_amount: int, time_start: float, time_last_log: float, time_now: float) -> None:
        """
        Update the status of the border computation process, including logging progress and estimated time remaining.

        Args:
            current_amount (int): Current number of borders processed.
            total_amount (int): Total number of borders to process.
            time_start (float): Start time of the computation.
            time_last_log (float): Time of the last log update.
            time_now (float): Current time.
        """
        elapsed_time = time_now - time_start + self.cache_time
        found_ratio = current_amount / total_amount if total_amount > 0 else 0
        print(f"Processed {current_amount}/{total_amount} ({found_ratio:.2%}) shared borders at {elapsed_time:.2f} seconds.")
        amount_delta = current_amount - last_log_amount
        if amount_delta == 0:
            print(f"No new borders processed since last log? {current_amount=} {last_log_amount=}")
            return
        time_delta = time_now - time_last_log
        current_rate = amount_delta / time_delta if time_delta > 0 else 0 # Borders per second since last log
        total_rate = current_amount / elapsed_time if elapsed_time > 0 else 0 # Total borders per second since start
        estimated_total_time = total_amount / current_rate
        estimated_time_remaining = (total_amount - current_amount) / current_rate
        estimated_total_time_adjusted = elapsed_time + estimated_time_remaining
        firstline = f"  Estimated time remaining: {estimated_time_remaining:.2f} seconds at current rate of {current_rate:.2f} borders/second and total rate of {total_rate:.2f} borders/second."
        secondline = f"  Estimated total time for processing all borders: {estimated_total_time_adjusted:.2f} seconds."
        if estimated_total_time_adjusted != estimated_total_time: 
            secondline += f" Original estimate based on current rate: {estimated_total_time:.2f} seconds."
        print(f"{secondline}\n{firstline}")
            
    def compute_borders_multiprocessing(self, num_processes: Optional[int] = None) -> None:
        """
        Compute the shared borders for the geometries in the context using multiprocessing.

        Args:
            num_processes (Optional[int]): Number of processes to use. If None, uses the number of CPU cores.
        """
        t3 = perf_counter()
        log_freq = 5  # Log every 5 seconds
        save_freq = 180  # Save every 180 seconds
        last_log_time = t3
        last_log_amount = len(self.borders)
        last_save_time = t3
        chunk_size = 500  # Number of border_ids to process in each chunk
        chunk_size = chunk_size * 15
        
        if num_processes is None:
            num_processes = multiprocessing.cpu_count()
            print(f"Using {num_processes} processes for multiprocessing.")
            
        # chunks = [list(self.border_exists.keys())[i:i + chunk_size] for i in range(0, len(self.border_exists), chunk_size)]
        # arg_chunks = [[(tup[0], tup[1], self.geoms[tup[1]], self.geoms[tup[1]]) for tup in chunk if tup not in self.borders] for chunk in chunks]
        # dividing up with this method results in program apparently freezing? try spreading the construction out slightly
        print(f"Dividing {len(self.border_exists)} border_ids into chunks of up to {chunk_size} border_ids each for multiprocessing...")
        arg_chunks = []
        tlast = perf_counter()
        target_keys = [tup for tup in self.border_exists.keys() if tup not in self.borders]
        for i in range(0, len(self.border_exists), chunk_size):
            # chunk = list(self.border_exists.keys())[i:i + chunk_size]
            chunk = target_keys[i:i + chunk_size]
            arg_chunk = [(tup[0], tup[1], self.geoms[tup[0]], self.geoms[tup[1]]) for tup in chunk if tup not in self.borders]
            arg_chunks.append(arg_chunk)
            tnow = perf_counter()
            if tnow - tlast > 5:
                print(f"Constructed {len(arg_chunks)} chunks of border_ids for multiprocessing in {tnow - tlast:.2f} seconds.")
                print(f"  Processed {i + len(chunk)}/{len(self.border_exists)} border_ids so far.")
                tlast = tnow
        print(f"Divided {len(self.border_exists)} border_ids into {len(arg_chunks)} chunks of up to {chunk_size} border_ids each for multiprocessing.")
        try:
            for arg_chunk in arg_chunks:
                if not arg_chunk or len(arg_chunk) == 0:
                    continue  # Skip empty chunks
                with multiprocessing.Pool(processes=num_processes) as pool:
                    # results = pool.map(self.compute_borders_chunk, chunk)
                    results = pool.map(compute_geom_border, arg_chunk)
                    num_failed = sum(1 for _, shared_geom in results if shared_geom is None)
                    if num_failed > 0:
                        print(f"Warning: {num_failed}/{len(results)} border computations failed in this chunk.")
                    for border_id, shared_geom in results:
                        if shared_geom:
                            self.borders[border_id] = shared_geom
                t_now = perf_counter()
                if t_now - last_log_time > log_freq:
                    self.compute_borders_status_update(len(self.borders), len(self.border_exists), last_log_amount, t3, last_log_time, t_now)
                    last_log_time = t_now
                    last_log_amount = len(self.borders)
                t_now = perf_counter()
                if t_now - last_save_time > save_freq and self.use_borders_cache:
                    self.cache_time += t_now - last_save_time
                    self.save_borders_cache()
                    last_save_time = t_now
        except KeyboardInterrupt as e:
            print("Processing interrupted by user.")
            if self.use_borders_cache:
                self.cache_time += perf_counter() - last_save_time
                self.save_borders_cache()
            raise e
        if self.use_borders_cache:
            self.cache_time += perf_counter() - last_save_time
            self.save_borders_cache()
        print(f"Completed multiprocessing computation of shared borders. Total borders found: {len(self.borders)}.")
        print(f"Total time for multiprocessing computation: {perf_counter() - t3:.2f} seconds.")
                
    def run_full_process(self) -> None:
        """
        Run the full process of computing shared border existence checks and shared borders.
        """
        self.load_exists_caches()
        self.compute_border_exists()
        self.load_borders_cache()
        self.compute_borders()
        
    def run_full_process_multiprocessing(self, num_processes: Optional[int] = None) -> None:
        """
        Run the full process of computing shared border existence checks and shared borders using multiprocessing.

        Args:
            num_processes (Optional[int]): Number of processes to use. If None, uses the number of CPU cores.
        """
        self.load_exists_caches()
        self.compute_border_exists()
        self.load_borders_cache()
        self.compute_borders_multiprocessing(num_processes=num_processes)
        

if __name__ == "__main__":
    t0 = perf_counter()
    # # Example usage of the BorderContext class
    # context = BorderContext.truncated_list(count=500, sampling=None)
    # context.disable_caching()  # Disable caching for this run
    # # context.run_full_process()
    # context.run_full_process_multiprocessing()
    
    # Full application run with multiprocessing and caching enabled
    context = BorderContext.full_list()
    context.enable_caching()  # Enable caching for this run
    # context.use_borders_cache = False  # Waste less time loading before we can test the listcomp
    context.run_full_process_multiprocessing()
    t1 = perf_counter()
    print(f"Total time for processing: {t1 - t0:.2f} seconds.")
    