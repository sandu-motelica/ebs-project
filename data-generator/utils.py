import random
import os
from math import floor

def get_exact_distribution_list(total_items, percentage):
    """creates a shuffled boolean list guaranteeing exact percentage"""
    true_count = floor(total_items * percentage)
    false_count = total_items - true_count
    
    dist = [True] * true_count + [False] * false_count
    random.shuffle(dist)
    return dist

def merge_files(temp_files, final_filename):
    """concatenates worker temp files into the final output file"""
    with open(final_filename, 'w') as outfile:
        for temp_file in temp_files:
            with open(temp_file, 'r') as infile:
                outfile.write(infile.read())
            os.remove(temp_file)