import json
import re
import matplotlib.pyplot as plt

def load_config(filepath="config.json"):
    with open(filepath, "r") as f:
        return json.load(f)

def analyze_publications(filepath, config):
    print("--- Analyzing Publications ---")
    
    total_pubs = 0
    min_found = {"value": float('inf'), "drop": float('inf'), "variation": float('inf')}
    max_found = {"value": float('-inf'), "drop": float('-inf'), "variation": float('-inf')}
    
    pub_pattern = re.compile(r'\(([^,]+),([^)]+)\)')

    with open(filepath, 'r') as f:
        for line in f:
            total_pubs += 1
            matches = pub_pattern.findall(line)
            for field, value in matches:
                if field in min_found:
                    val_float = float(value)
                    min_found[field] = min(min_found[field], val_float)
                    max_found[field] = max(max_found[field], val_float)

    print(f"Total Publications Generated: {total_pubs}")
    
    print("\nRange Verification:")
    for field in ["value", "drop", "variation"]:
        expected_min, expected_max = config["structure"][f"{field}_range"]
        print(f" - {field}: Expected [{expected_min}, {expected_max}] | Actual Found [{min_found[field]}, {max_found[field]}]")
        if min_found[field] >= expected_min and max_found[field] <= expected_max:
            print(f"   [OK] {field} values are strictly within the expected range.")
        else:
            print(f"   [ERROR] {field} values exceeded boundaries!")
            
    print("\n")

def analyze_subscriptions(filepath, config):
    print("--- Analyzing Subscriptions ---")
    
    total_subs = 0
    field_counts = {field: 0 for field in config["weights"]["fields"].keys()}
    company_eq_count = 0
    company_total_count = 0
    
    sub_pattern = re.compile(r'\(([^,]+),([^,]+),([^)]+)\)')

    with open(filepath, 'r') as f:
        for line in f:
            total_subs += 1
            matches = sub_pattern.findall(line)
            
            for field, operator, _ in matches:
                if field in field_counts:
                    field_counts[field] += 1
                
                if field == "company":
                    company_total_count += 1
                    if operator == "=":
                        company_eq_count += 1

    print(f"Total Subscriptions Generated: {total_subs}")
    
    actual_field_percentages = {f: (c / total_subs) * 100 for f, c in field_counts.items()}
    actual_company_eq_percentage = (company_eq_count / company_total_count) * 100 if company_total_count > 0 else 0
        
    return actual_field_percentages, actual_company_eq_percentage, total_subs

def plot_statistics(config, actual_field_percentages, actual_eq_percentage):
    fields = list(config["weights"]["fields"].keys())
    expected_freqs = [config["weights"]["fields"][f] * 100 for f in fields]
    actual_freqs = [actual_field_percentages[f] for f in fields]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 6))
    
    x = range(len(fields))
    width = 0.35
    
    ax1.bar([i - width/2 for i in x], expected_freqs, width, label='Expected (%)', color='lightblue', edgecolor='black')
    ax1.bar([i + width/2 for i in x], actual_freqs, width, label='Actual Generated (%)', color='steelblue', edgecolor='black')
    
    ax1.set_ylabel('Percentage (%)')
    ax1.set_title('Subscription Field Presence Guarantee')
    ax1.set_xticks(x)
    ax1.set_xticklabels(fields)
    ax1.legend()
    ax1.set_ylim(0, 110)
    
    for i in x:
        ax1.text(i - width/2, expected_freqs[i] + 1, f"{expected_freqs[i]:.1f}%", ha='center', fontsize=9)
        ax1.text(i + width/2, actual_freqs[i] + 1, f"{actual_freqs[i]:.1f}%", ha='center', fontsize=9)

    expected_eq = config["weights"]["equality"]["company"] * 100
    
    labels = ['Expected (=)', 'Actual Generated (=)']
    values = [expected_eq, actual_eq_percentage]
    
    bars = ax2.bar(labels, values, width=0.5, color=['lightcoral', 'firebrick'], edgecolor='black')
    ax2.set_ylabel('Percentage (%)')
    ax2.set_title('Equality Operator (=) Frequency in "company" field')
    ax2.set_ylim(0, 110)
    
    for bar in bars:
        yval = bar.get_height()
        ax2.text(bar.get_x() + bar.get_width()/2, yval + 1, f"{yval:.1f}%", ha='center', va='bottom', fontsize=10)

    plt.tight_layout()
    
    plt.savefig("results.png", dpi=300, bbox_inches='tight')
    
    plt.show()

def main():
    config = load_config("config.json")
    
    analyze_publications("publications.txt", config)
    
    actual_field_percentages, actual_eq_percentage, total_subs = analyze_subscriptions("subscriptions.txt", config)
    
    plot_statistics(config, actual_field_percentages, actual_eq_percentage)

if __name__ == '__main__':
    main()