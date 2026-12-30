# Undergrid
An easy to use locally hostable decentralized cloud capable of running on heterogeneous machines, with an automatic load balancer and parallelizer to automatically split tasks between nodes.

Every machine on the network runs the same binary. Nodes find each other over [Tailscale](https://tailscale.com) (or mDNS on one local network), elect a leader with Raft, and report their CPU, memory, and disk to that leader. Submit a job of Docker tasks to any node and the leader places each task on whichever machine fits it best, respecting the dependency graph between tasks.

## Requirements
```
rust
docker (with docker compose)
protobuf-compiler
tailscale (to connect more than one machine)
```

## Cluster token
All nodes and the CLI share one token, and requests without it are rejected. Create it once
```
mkdir -p ~/.undergrid
(umask 077; openssl rand -hex 32 > ~/.undergrid/token)
```
Then copy `~/.undergrid/token` to every other machine. Anyone with the token can run containers on all nodes.

The token is not encrypted by Undergrid itself. Tailscale encrypts all traffic, so only use `--bind` on networks you trust. Nodes send the token to every online machine of the tailnet while looking for agents, so do not use a tailnet with machines of people you do not trust.

## Running a node
Clone the repository
```
git clone https://github.com/Rosnaky/undergrid.git
```

Join each machine to the same tailnet with `tailscale up`, then start a node on it. Use the same port on every machine.
```
cargo run -p agent -- --port <PORT>
```

The node listens only on the machine's Tailscale address, so it is not reachable from the local network or the internet. Every 10 seconds it looks for agents on the other online machines of the tailnet. Joins and departures are managed through Raft consensus.

Without Tailscale the node listens on `127.0.0.1`. This is handy for trying several nodes on one machine, each on its own port. To use another network, pass this machine's address on it with `--bind <IP>`. Such nodes find each other over mDNS.

### Joining two clusters
Two nodes that both have jobs or apps from before do not join, since one side would lose them. To join anyway, choose the node whose jobs and apps you can lose, stop its agent, delete `jobs-<PORT>.bin` and `raft-<PORT>.json` in its `~/.undergrid`, and start it again. The volumes of its apps are kept.

## Submitting a job
A job is a TOML file listing Docker tasks and what each one needs. Tasks with `depends_on` wait for their dependencies to finish; everything else runs in parallel across the cluster.
```toml
# test-job.toml

[job]
id = "hello-world"

[tasks.greet]
image = "alpine:latest"
command = ["echo", "hello from undergrid!"]
cpu_cores = 0.5
memory_bytes = 67108864
disk_bytes = 1000000
depends_on = []
timeout_s = 30

[tasks.farewell]
image = "alpine:latest"
command = ["echo", "goodbye from undergrid!"]
cpu_cores = 0.5
memory_bytes = 67108864
disk_bytes = 1000000
depends_on = ["greet"]
timeout_s = 30
```

Tasks can also take environment variables, useful for containers that need credentials:
```toml
[tasks.start_pineventory.env]
DISCORD_TOKEN = ""
DB_URL = ""
```

Send it to any node on the network, it doesn't have to be the leader. Requests are forwarded for you. `<NODE_IP>` is the node's Tailscale address (`tailscale ip -4`), or `127.0.0.1` without Tailscale.
```
cargo run -p cli -- --node http://<NODE_IP>:<PORT> submit path/to/test-job.toml
```

Then check on it
```
cargo run -p cli -- --node http://<NODE_IP>:<PORT> status <job_id>
```

## Running an app
An app is a `docker-compose.yml` that keeps running, like a website with its database. All of its containers run on one node. Add an `undergrid.toml` next to it
```toml
[app]
id = "pineventory"
cpu_cores = 1.0
memory_bytes = 1073741824
disk_bytes = 5368709120
gpu = false
files = ["deploy/backup.sh"]
```

`files` lists the files and folders that the containers mount. They are sent to the node together with `docker-compose.yml` and `.env`, encrypted with the cluster token. Keep data in named volumes, other folders of the machine cannot be mounted. Images have to be in a registry, nodes do not build them.
```
cargo run -p cli -- --node http://<NODE_IP>:<PORT> app deploy path/to/folder
cargo run -p cli -- --node http://<NODE_IP>:<PORT> app status
cargo run -p cli -- --node http://<NODE_IP>:<PORT> app logs <app> [service]
```

Deploy again to update an app. This also pulls new images. `app stop`, `app start` and `app remove` do what they say, and the volumes stay on the node. An app also stays on its node when that node goes offline, since its data is there.

A service that crashes is restarted. If it has a `healthcheck` in `docker-compose.yml` and a `restart` policy, it is also restarted when it becomes unhealthy. The wait between restarts grows up to 5 minutes, and `app status` shows the health and how often a service was restarted.

If an app does not recover within 10 minutes, it moves to another node with enough room, together with its data. All of its services stop during the move. It does not go back to a node where it failed within the last day, and stays where it is if there is no other node.

### Moving data
Copy files into a volume, copy a volume to your machine, or move an app with all of its volumes to another node. The app stops while its data is copied and starts again afterwards.
```
cargo run -p cli -- --node http://<NODE_IP>:<PORT> app push <app> <volume> path/to/folder
cargo run -p cli -- --node http://<NODE_IP>:<PORT> app pull <app> <volume> path/to/new-folder
cargo run -p cli -- --node http://<NODE_IP>:<PORT> app move <app> <hostname>
```

`<volume>` is the name in `docker-compose.yml`. `push` puts the contents of the folder into the volume, and refuses if there are files already unless you add `--replace`, which deletes them. The volume needs free space for both the old and the new files.

Files of a folder get the owner of the volume. Use a path that ends with `.tar` to keep the owners instead, for example to bring in a database from a volume on your machine. Stop the database first
```
docker run --rm -v <local volume>:/v alpine:3 tar -C /v -cf - . > db.tar
cargo run -p cli -- --node http://<NODE_IP>:<PORT> app push <app> <volume> db.tar --replace
```

If a move fails, the app starts again where it was. The new node needs free space for the volumes, and for its older copy if it still has one. After a move the old volumes are kept for at least 10 minutes and deleted once the app is healthy on its new node.

## Architecture
Nodes talk to each other over gRPC, with the message and service definitions in `proto/undergrid.proto`.

A node reads the online machines from `tailscale status` and registers with every agent it finds there. Without Tailscale it advertises itself as `_undergrid._tcp.local.` over mDNS and browses for the same. Raft then decides who leads: followers send heartbeats with their latest resource snapshot, and a leader that stops hearing from a peer for ten seconds drops it from the cluster.

The leader owns every job and copies the job table to all nodes. A job is accepted once a majority has it, so it survives the loss of the leader. Every node also saves the table to `~/.undergrid`, so jobs are still there after all nodes restart. The status of the last 100 finished jobs is kept.

A leader that cannot reach a majority steps down, so the cluster needs a majority to work: with 3 nodes one may fail, with 2 nodes none. Nodes remember each other after a restart. If a machine is gone for good, tell one of the others
```
cargo run -p cli -- --node http://<NODE_IP>:<PORT> node remove <hostname>
```

A task whose node disappears is started again on another node, so tasks should be safe to run twice.

The leader walks the task graph each tick, hands the ready tasks to the DRF scheduler along with what each node has free after the tasks already placed there, and dispatches the resulting assignments. The scheduler orders tasks by their dominant resource share and places each one on the node it fits most tightly, so small tasks aren't starved by large ones and the cluster stays packed. Receiving nodes run the container through `docker run` and report stdout, stderr, and the exit code back to the leader, which advances the job until every task has finished or one has failed.

## Repository
```
.
|-- crates
|   |-- agent                // Node agent
|   |   |-- src
|   |   |   |-- client       // Server client
|   |   |   |-- config       // Node configuration
|   |   |   |-- node         // Node discovery and runtime
|   |   |   |-- orchestrator // Inter-node job orchestrator
|   |   |   |-- server       // Server
|   |   |   `-- system       // System diagnostics and resources
|   |   `-- tests
|   |-- cli                  // Command line interface
|   |   `-- src
|   |-- mesh                 // Mesh transport layer for communications
|   |   `-- src
|   |       `-- conversions  // Conversions between transport layer and application types
|   |-- raft                 // Raft Consensus algorithm
|   |   |-- src
|   |   `-- tests
|   |-- runtime              // Job execution
|   |   |-- src
|   |   |   |-- executor
|   |   |   |-- job
|   |   |   `-- task
|   |   `-- tests
|   `-- scheduler            // Intra-node task scheduler
|       |-- src
|       |   `-- drf          // Dominant resource fairness scheduler
|       `-- tests
|-- docs
`-- proto                    // Transport layer message definitions
```
