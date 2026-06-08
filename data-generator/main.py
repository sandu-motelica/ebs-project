import json
import time
from concurrent.futures import ProcessPoolExecutor
from utils import merge_files
from generators import worker_generate_publications, worker_generate_subscriptions

def load_config(filepath="config.json"):
    with open(filepath, "r") as f:
        return json.load(f)

def main():
    config = load_config()
    
    TOTAL_PUBLICATIONS = config["execution"]["publications_count"]
    TOTAL_SUBSCRIPTIONS = config["execution"]["subscriptions_count"]
    PARALLELISM_FACTOR = config["execution"]["parallelism_factor"]
    
    print(f"Starting generation with {PARALLELISM_FACTOR} processes...")
    start_time = time.time()
    
    pub_chunk = TOTAL_PUBLICATIONS // PARALLELISM_FACTOR
    sub_chunk = TOTAL_SUBSCRIPTIONS // PARALLELISM_FACTOR
    
    pub_temp_files = []
    sub_temp_files = []
    
    # ProcessPoolExecutor creates actual OS processes
    with ProcessPoolExecutor(max_workers=PARALLELISM_FACTOR) as executor:
        pub_futures = [
            executor.submit(
                worker_generate_publications, i,
                pub_chunk,
                config["structure"]
            ) for i in range(PARALLELISM_FACTOR)
        ]
        
        sub_futures = [
            executor.submit(
                worker_generate_subscriptions, i,
                sub_chunk,
                config["structure"],
                config["weights"]["fields"], config["weights"]["equality"]
            ) for i in range(PARALLELISM_FACTOR)
        ]
        
        for future in pub_futures:
            pub_temp_files.append(future.result())
            
        for future in sub_futures:
            sub_temp_files.append(future.result())

    # merge outputs
    print("Merging worker files...")
    merge_files(pub_temp_files, "publications.txt")
    merge_files(sub_temp_files, "subscriptions.txt")
    
    end_time = time.time()
    
    print("Generation Complete!")
    print(f"Target Publications: {TOTAL_PUBLICATIONS}")
    print(f"Target Subscriptions: {TOTAL_SUBSCRIPTIONS}")
    print(f"Time Taken: {end_time - start_time:.4f} seconds")

if __name__ == '__main__':
    main()