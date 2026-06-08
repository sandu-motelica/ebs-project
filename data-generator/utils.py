import random
import os
from math import floor


def get_exact_boolean_list(total_items, true_count):
    """creates a shuffled boolean list guaranteeing an exact number of True values"""
    false_count = total_items - true_count
    dist = [True] * true_count + [False] * false_count
    random.shuffle(dist)
    return dist


def get_exact_distribution_list(total_items, percentage):
    """creates a shuffled boolean list guaranteeing exact percentage"""
    true_count = floor(total_items * percentage)
    return get_exact_boolean_list(total_items, true_count)


def distribute_true_counts(capacities, total_true):
    """distributes an exact number of True values across buckets with fixed capacities"""
    total_capacity = sum(capacities)
    if total_true > total_capacity:
        raise ValueError("total_true cannot exceed total capacity")

    assignments = []
    remainders = []

    for index, capacity in enumerate(capacities):
        exact_share = (capacity * total_true) / total_capacity if total_capacity else 0
        assigned = min(capacity, floor(exact_share))
        assignments.append(assigned)
        remainders.append((exact_share - assigned, index))

    remaining = total_true - sum(assignments)
    for _, index in sorted(remainders, reverse=True):
        if remaining == 0:
            break
        if assignments[index] < capacities[index]:
            assignments[index] += 1
            remaining -= 1

    return assignments

def merge_files(temp_files, final_filename):
    """concatenates worker temp files into the final output file"""
    with open(final_filename, 'w') as outfile:
        for temp_file in temp_files:
            with open(temp_file, 'r') as infile:
                outfile.write(infile.read())
            os.remove(temp_file)
