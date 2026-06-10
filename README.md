# Content-Based Publish/Subscribe System

This project implements a local content-based publish/subscribe architecture with:

- 1-2 publishers generating a continuous publication feed
- 2-3 brokers connected in an overlay network
- 2-3 subscribers registering subscriptions through random entry brokers
- distributed subscription routing and multi-hop publication forwarding

## Project Structure

- [data-generator](./data-generator): generates publication and subscription datasets
- [common/parser.py](./common/parser.py): parses publications and subscriptions from text files
- [common/matcher.py](./common/matcher.py): performs content-based matching
- [common/protocol.py](./common/protocol.py): defines the JSON-over-TCP message protocol
- [broker.py](./broker.py): broker node implementation
- [subscriber.py](./subscriber.py): subscriber node implementation
- [publisher.py](./publisher.py): publisher node implementation
- [run_system.py](./run_system.py): starts the full system and writes evaluation results
- [config_system.json](./config_system.json): main evaluation configuration
- [config_system_small.json](./config_system_small.json): small demo configuration

## How It Works

Subscribers connect to a random broker, register themselves, and send subscriptions.  
Each subscription is routed to a target broker chosen by hashing the subscriber ID and subscription ID, so subscriptions from the same subscriber are balanced across multiple brokers. The broker overlay is respected during this phase: brokers use BFS over the neighbor graph to forward subscriptions hop-by-hop toward the target, and `route_path` records the effective path.

Publishers send publications into the broker overlay.  
Each broker checks only its local subscriptions, notifies matching subscribers, and forwards the publication to unvisited neighbors using the `visited_brokers` field.

## Run

Requirements:

- Python 3.12 or newer

Generate input data:

```powershell
cd data-generator
python main.py
cd ..
```

Run a small demo:

```powershell
python run_system.py --config config_system_small.json
```

Run the main evaluation:

```powershell
python run_system.py --config config_system.json
```

By default, `run_system.py` now launches brokers, subscribers, and publishers as
separate Python processes. If you want the old single-process orchestration for
comparison, set `"node_execution_mode": "inprocess"` in the system config.

## Results

The orchestrator writes results to JSON and CSV files in the configured output folder:

- `results/`
- `results_small/`

These files include:

- total registered subscriptions
- total notifications delivered
- distinct publications delivered
- average end-to-end latency
- per-broker routing and processing statistics
