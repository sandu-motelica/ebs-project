import random
from utils import get_exact_distribution_list

def worker_generate_publications(worker_id, count, config_structure):
    """generates a chunk of publications and saves them to a temp file"""
    filename = f"temp_pub_{worker_id}.txt"
    
    companies = config_structure["companies"]
    dates = config_structure["dates"]
    v_min, v_max = config_structure["value_range"]
    d_min, d_max = config_structure["drop_range"]
    var_min, var_max = config_structure["variation_range"]
    
    with open(filename, 'w') as f:
        for _ in range(count):
            company = random.choice(companies)
            value = round(random.uniform(v_min, v_max), 2)
            drop = round(random.uniform(d_min, d_max), 2)
            variation = round(random.uniform(var_min, var_max), 2)
            date = random.choice(dates)
            
            pub_str = f"{{(company,\"{company}\");(value,{value});(drop,{drop});(variation,{variation});(date,{date})}}\n"
            f.write(pub_str)
            
    return filename

def worker_generate_subscriptions(worker_id, count, config_structure, field_weights, equality_weights):
    """generates a chunk of subscriptions with exact distributions"""
    filename = f"temp_sub_{worker_id}.txt"
    other_operators = config_structure["other_operators"]
    
    # precalculate exact presence distribution for each field
    presence_lists = {}
    for field, freq in field_weights.items():
        presence_lists[field] = get_exact_distribution_list(count, freq)
        
    # equality distribution
    equality_lists = {}
    for field, eq_freq in equality_weights.items():
        present_count = presence_lists[field].count(True)
        equality_lists[field] = get_exact_distribution_list(present_count, eq_freq)

    subs_in_memory = [[] for _ in range(count)]

    for field in field_weights.keys():
        for i in range(count):
            is_present = presence_lists[field].pop() 
            
            if is_present:
                if field in equality_lists:
                    is_equal = equality_lists[field].pop()
                    op = "=" if is_equal else random.choice(other_operators)
                else:
                    op = random.choice(other_operators)
                
                if field == "company":
                    val = f"\"{random.choice(config_structure['companies'])}\""
                elif field == "date":
                    val = f"\"{random.choice(config_structure['dates'])}\""
                elif field == "value":
                    val = str(round(random.uniform(*config_structure['value_range']), 2))
                elif field == "drop":
                    val = str(round(random.uniform(*config_structure['drop_range']), 2))
                elif field == "variation":
                    val = str(round(random.uniform(*config_structure['variation_range']), 2))
                    
                subs_in_memory[i].append(f"({field},{op},{val})")
                
    # resolve empty subscriptions by borrowing from rich ones
    empty_indices = [i for i, s in enumerate(subs_in_memory) if len(s) == 0]
    rich_indices = [i for i, s in enumerate(subs_in_memory) if len(s) > 1]
    
    for e_idx in empty_indices:
        if not rich_indices:
            break
            
        r_idx = rich_indices[-1]
        
        # borrow one condition
        borrowed_cond = subs_in_memory[r_idx].pop()
        subs_in_memory[e_idx].append(borrowed_cond)
        
        # if the rich subscription now only has 1 condition, it can't lend anymore
        if len(subs_in_memory[r_idx]) == 1:
            rich_indices.pop()

    with open(filename, 'w') as f:
        for conditions in subs_in_memory:
            sub_str = "{" + ";".join(conditions) + "}\n"
            f.write(sub_str)
                
    return filename