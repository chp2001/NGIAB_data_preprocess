import logging
import sqlite3
import struct
from pathlib import Path
import sys
from typing import Any, Dict, List, Set, Tuple
import duckdb
import pyproj
from data_processing.file_paths import FilePaths
from data_processing.gpkg_utils import blob_to_geometry, convert_to_5070
from shapely.geometry import Point, LineString, Polygon
from shapely.geometry.base import BaseGeometry
from shapely.ops import transform
from shapely.wkb import loads
import pickle

logger = logging.getLogger(__name__)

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

if __name__ == "__main__":
    # import performance testing modules
    from time import perf_counter
    import cProfile
    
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