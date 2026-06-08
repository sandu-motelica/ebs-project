import json
import time
from math import floor
from concurrent.futures import ProcessPoolExecutor
from utils import distribute_true_counts, merge_files
from generators import worker_generate_publications, worker_generate_subscriptions

def load_config(filepath="config.json"):
    with open(filepath, "r") as f:
        return json.load(f)


def split_counts(total, parts):
    base = total // parts
    remainder = total % parts
    return [base + (1 if i < remainder else 0) for i in range(parts)]


def generate_publications(config, total_publications, parallelism_factor, output_file):
    pub_counts = split_counts(total_publications, parallelism_factor)
    pub_temp_files = []

    with ProcessPoolExecutor(max_workers=parallelism_factor) as executor:
        pub_futures = [
            executor.submit(
                worker_generate_publications,
                i,
                pub_counts[i],
                config["structure"],
                "pub",
            )
            for i in range(parallelism_factor)
        ]

        for future in pub_futures:
            pub_temp_files.append(future.result())

    merge_files(pub_temp_files, output_file)


def generate_subscriptions(
    config,
    total_subscriptions,
    parallelism_factor,
    output_file,
    equality_overrides,
    temp_prefix,
):
    sub_counts = split_counts(total_subscriptions, parallelism_factor)
    sub_temp_files = []
    equality_weights = dict(config["weights"]["equality"])
    equality_weights.update(equality_overrides)
    field_weights = config["weights"]["fields"]

    presence_plan = {}
    for field, freq in field_weights.items():
        total_present = floor(total_subscriptions * freq)
        presence_plan[field] = distribute_true_counts(sub_counts, total_present)

    equality_plan = {}
    for field, eq_freq in equality_weights.items():
        total_present = sum(presence_plan[field])
        total_equal = floor(total_present * eq_freq)
        equality_plan[field] = distribute_true_counts(presence_plan[field], total_equal)

    with ProcessPoolExecutor(max_workers=parallelism_factor) as executor:
        sub_futures = [
            executor.submit(
                worker_generate_subscriptions,
                i,
                sub_counts[i],
                config["structure"],
                {field: presence_plan[field][i] for field in field_weights},
                {field: equality_plan[field][i] for field in equality_weights},
                temp_prefix,
            )
            for i in range(parallelism_factor)
        ]

        for future in sub_futures:
            sub_temp_files.append(future.result())

    merge_files(sub_temp_files, output_file)

def main():
    config = load_config()
    
    TOTAL_PUBLICATIONS = config["execution"]["publications_count"]
    TOTAL_SUBSCRIPTIONS = config["execution"]["subscriptions_count"]
    PARALLELISM_FACTOR = config["execution"]["parallelism_factor"]
    PUBLICATIONS_OUTPUT = config["execution"].get("publications_output", "publications.txt")
    SUBSCRIPTION_SCENARIOS = config["execution"].get(
        "subscription_scenarios",
        [
            {
                "name": "default",
                "output": "subscriptions.txt",
                "equality_overrides": config["weights"].get("equality", {}),
            }
        ],
    )
    
    print(f"Starting generation with {PARALLELISM_FACTOR} processes...")
    start_time = time.time()

    print(f"Generating publications -> {PUBLICATIONS_OUTPUT}")
    generate_publications(config, TOTAL_PUBLICATIONS, PARALLELISM_FACTOR, PUBLICATIONS_OUTPUT)

    for scenario in SUBSCRIPTION_SCENARIOS:
        scenario_name = scenario["name"]
        output_file = scenario["output"]
        equality_overrides = scenario.get("equality_overrides", {})

        print(f"Generating subscriptions for scenario '{scenario_name}' -> {output_file}")
        generate_subscriptions(
            config,
            TOTAL_SUBSCRIPTIONS,
            PARALLELISM_FACTOR,
            output_file,
            equality_overrides,
            f"sub_{scenario_name}",
        )
    
    end_time = time.time()
    
    print("Generation Complete!")
    print(f"Target Publications: {TOTAL_PUBLICATIONS}")
    print(f"Target Subscriptions: {TOTAL_SUBSCRIPTIONS}")
    print(f"Subscription Scenarios: {len(SUBSCRIPTION_SCENARIOS)}")
    print(f"Time Taken: {end_time - start_time:.4f} seconds")

if __name__ == '__main__':
    main()
