# Undergrid
An easy to use locally hostable decentralized cloud capable of running on heterogeneous machines, with an automatic load balancer and parallelizer to automatically split tasks between nodes.

Every machine on the network runs the same binary. Nodes find each other over [Tailscale](https://tailscale.com) (or mDNS on one local network), elect a leader with Raft, and report their CPU, memory, and disk to that leader. Submit a job of Docker tasks to any node and the leader places each task on whichever machine fits it best, respecting the dependency graph between tasks.

## Installing
Every machine needs Linux (or WSL) with systemd, and
```
rust
docker (with docker compose)
tailscale (to connect more than one machine)
```

With more than one machine, join each of them to the same tailnet with `sudo tailscale up` first. Then
```
git clone https://github.com/Rosnaky/undergrid.git
cd undergrid
./install.sh
```

This installs what the build needs, like `protobuf-compiler`, builds Undergrid, starts the agent as a service and installs the `undergrid` command. The agent also starts at boot. You can delete the repository afterwards.

The first machine creates a token in `~/.undergrid/token`. **Copy it to the other machines before you install there**, since requests without it are rejected. [Adding a machine](#adding-a-machine) has all the steps. Anyone with the token can read and change the data and settings of all apps, and can run containers on all nodes.

To use only one machine, or to try it without Tailscale, run `./install.sh --bind 127.0.0.1`.

The commands below need the address of any node. `<NODE_IP>` is its Tailscale address (`tailscale ip -4`), or `127.0.0.1` without Tailscale. An alias saves typing
```
alias ug="undergrid --node http://$(tailscale ip -4):7070"
```

See what the agent does with `journalctl -u undergrid -f`. To uninstall it
```
sudo systemctl disable --now undergrid
sudo rm /etc/systemd/system/undergrid.service /usr/local/bin/undergrid /usr/local/bin/undergrid-agent
rm -r ~/.undergrid/bin
```
This does not stop running apps, so remove those first.

### Updating
Every merge to `main` is published as a release. Update all nodes, or only one, from any machine with the `undergrid` command
```
undergrid --node http://<NODE_IP>:7070 node list
undergrid --node http://<NODE_IP>:7070 node update [hostname]
undergrid --node http://<NODE_IP>:7070 node update [hostname] --commit <hash>
```
With `--commit` they get the version of that commit instead of the latest one, for example to go back. It has to be a commit on `main`. The next `node update` without it installs the latest version again.

Nodes are updated one after another, and running apps are not stopped. If a new version does not work, the bootloader goes back to the old one. The update stops at the first node that could not be updated, for example because it is running a task. Try again later, or update the others by their hostname. Nodes that are offline are not listed and not updated, so run it again when they are back.

There are releases for Linux on x86-64 (Intel and AMD) and ARM64, like a Raspberry Pi or a Linux VM on an Apple silicon Mac. The agent does not run on macOS itself, but each release also has the command line tool for it, `undergrid-cli-macos-aarch64.tar.gz`. With both kinds of processors in a cluster, the images of your apps have to support both.

To install your own changes, run `./install.sh` in the repository again. It keeps the options of the last install. Nodes from before this command existed also need that once.

### Window instead of commands
`undergrid-ui` can do everything the `undergrid` command does. Get it for Windows or Linux from the [latest release](https://github.com/Rosnaky/undergrid/releases/latest), or start it from the repository with `cargo run --release -p ui`.

The PC does not have to be a node, but it has to be on the same tailnet. Enter the Tailscale address of any node, and the token from `~/.undergrid/token` on that node. The token is saved in the same place on this PC, so only do this on a PC you trust.

Open an app to look inside of it on whichever machine it runs
- **Settings:** the `.env`, `undergrid.toml` and the other files it was deployed with. Saving deploys the app again, which restarts it. The `id` and `files` in `undergrid.toml` can only be changed in the folder.
- **Files:** look at the files in its volumes and edit text files up to 1 MB. The app stays on.
- **Commands:** run a command inside of one of its containers. For a database, use the tool that is in its container, like `psql -U <user> -c "select * from items limit 20"` for Postgres.

The folder you deployed from does not change, so use "Save to folder" after you changed the settings. If something went wrong with the data, the way back is the last [copy](#copies-of-apps).

Windows warns about the program the first time, since it is not signed. On Linux without a full desktop, and on WSL, install `zenity` for "Browse...", or type the path.

On WSL, resizing the window can close the program with `Broken pipe`. Start it without Wayland instead
```
env -u WAYLAND_DISPLAY cargo run --release -p ui
```

### Adding a machine
From a fresh Ubuntu, Debian or WSL to a node of your cluster. On WSL, first put `systemd=true` under `[boot]` in `/etc/wsl.conf` and run `wsl --shutdown` in Windows.

**1.** On a machine that is already a node, make sure that others can reach it and show its token. A node that was installed with `--bind 127.0.0.1` needs `./install.sh --port 7070` once to switch to Tailscale.
```
tailscale ip -4
cat ~/.undergrid/token
```

**2.** On the new machine, install Rust, Docker and Tailscale. With Docker Desktop on WSL, skip the two Docker lines and turn on the WSL integration in its settings.
```
sudo apt-get update && sudo apt-get install -y curl git
curl -sSf https://sh.rustup.rs | sh -s -- -y
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker $USER
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up
```
Sign in to the same tailnet, then log out and in again so that you can use `cargo` and `docker`. In the Tailscale admin console, turn off key expiry for the machine, or it leaves the cluster after 180 days.

**3.** Save the token. Paste it, then press Enter and Ctrl+D.
```
mkdir -p ~/.undergrid
(umask 077 && cat > ~/.undergrid/token)
```

**4.** Install Undergrid. Every node has to use the same port.
```
git clone https://github.com/Rosnaky/undergrid.git
cd undergrid
./install.sh
```

**5.** Check that it joined. The log should say `Joined node` within a minute, and `app status` should list the same apps as on the other machines.
```
journalctl -u undergrid | grep "Joined node"
undergrid --node http://$(tailscale ip -4):7070 app status
```

If it did not join, check that both machines are online in `tailscale status`, and that the token and the port are the same. New tasks and apps can now be placed on the machine, and apps that keep failing can move there. Turn off automatic sleep if it should run apps.

### Network
The node listens only on the machine's Tailscale address, so it is not reachable from the local network or the internet. Every 10 seconds it looks for agents on the other online machines of the tailnet, on the same port. Once it belongs to a cluster, it does not start without an address that the others can reach.

The token is not encrypted by Undergrid itself. Tailscale encrypts all traffic, so only use `--bind` on networks you trust. Nodes send the token to every online machine of the tailnet while looking for agents, so do not use a tailnet with machines of people you do not trust.

With `--bind <IP>` nodes use this address instead and find each other over mDNS.

## Running an app
An app is a `docker-compose.yml` that keeps running, like a website with its database. All of its containers run on one node. Add an `undergrid.toml` next to it
```toml
[app]
id = "pineventory"
cpu_cores = 1.0
memory_bytes = 1073741824
disk_bytes = 5368709120
gpu = false
files = ["deploy/backup.sh", "deploy/funnel.json", "config"]
```

`files` lists the files and folders that the containers mount. They are sent to the node together with `docker-compose.yml` and `.env`, encrypted with the cluster token. Keep data in named volumes, other folders of the machine cannot be mounted. Images have to be in a registry, nodes do not build them.
```
undergrid --node http://<NODE_IP>:7070 app deploy path/to/folder
undergrid --node http://<NODE_IP>:7070 app status
undergrid --node http://<NODE_IP>:7070 app logs <app> [service]
```

Deploy again to update an app. This also pulls new images. If you raise its limits above what is free on its node, it moves to another node with its data. If no node has enough room, the deploy is refused and the app keeps running as before. `app stop` and `app start` keep everything in place. An app also stays on its node when that node goes offline, until you [recover it](#copies-of-apps) or [Undergrid does](#recovering-automatically).

A service that crashes is restarted. If it has a `healthcheck` in `docker-compose.yml` and a `restart` policy, it is also restarted when it becomes unhealthy. The wait between restarts grows up to 5 minutes, and `app status` shows the health and how often a service was restarted.

If an app does not recover within 10 minutes, it moves to another node with enough room, together with its data. All of its services stop during the move. It does not go back to a node where it failed within the last day, and stays where it is if there is no other node.

### Switching an existing app to Undergrid
This is how [Pineventory](https://github.com/Rosnaky/pineventory) moves from plain `docker compose` to Undergrid on the same machine. Do it while this is the only node, so that the app is placed here.

**1.** Get a second copy of the app with your settings. The old one stays as it is, in case you want to go back.
```
git clone https://github.com/Rosnaky/pineventory.git ~/pineventory-undergrid
cd ~/pineventory-undergrid
cp ~/pineventory/.env .
mkdir -p config && cp -r ~/pineventory/config/. config/
```

**2.** Add a `TS_AUTHKEY` to the new `.env`, as described in the README of Pineventory. Another app needs its own `undergrid.toml`, named volumes instead of folders with data, and no services that keep crashing, since the app would count as broken.

**3.** Stop the old app and everything that starts it again. Do not add `-v` to `down`, it deletes the database.
```
sudo systemctl disable --now pineventory-update.timer
cd ~/pineventory && docker compose down
```
If Tailscale Funnel runs on the machine itself, turn it off and give the machine another name, so that the app can take over the address.
```
sudo tailscale funnel reset
sudo tailscale set --hostname=<new name>
```

**4.** Copy the database before the first start. Otherwise the bot starts with an empty one, creates a new Google Sheet and announces it on Discord. The names contain the port of the node and the `id` of the app.
```
docker volume create \
  --label com.docker.compose.project=undergrid-7070-pineventory \
  --label com.docker.compose.volume=postgres \
  undergrid-7070-pineventory_postgres
docker run --rm -v pineventory_postgres:/from:ro \
  -v undergrid-7070-pineventory_postgres:/to alpine:3 cp -a /from/. /to/
```

**5.** Start it, and check that your data is there before you delete the old volume.
```
undergrid --node http://<NODE_IP>:7070 app deploy ~/pineventory-undergrid
undergrid --node http://<NODE_IP>:7070 app status
```

To go back, run `app remove --keep-volumes` and start the old folder with `docker compose up -d`. Changes made in between are only in the new volume.

### Moving data
Copy files into a volume, copy a volume to your machine, or move an app with all of its volumes to another node. The app stops while its data is copied and starts again afterwards.
```
undergrid --node http://<NODE_IP>:7070 app push <app> <volume> path/to/folder
undergrid --node http://<NODE_IP>:7070 app pull <app> <volume> path/to/new-folder
undergrid --node http://<NODE_IP>:7070 app move <app> <hostname>
```

`<volume>` is the name in `docker-compose.yml`. `push` puts the contents of the folder into the volume, and refuses if there are files already unless you add `--replace`, which deletes them. The volume needs free space for both the old and the new files.

Files of a folder get the owner of the volume. Use a path that ends with `.tar` to keep the owners instead, for example to bring in a database from a volume on your machine. Stop the database first
```
docker run --rm -v <local volume>:/v alpine:3 tar -C /v -cf - . > db.tar
undergrid --node http://<NODE_IP>:7070 app push <app> <volume> db.tar --replace
```

If a move fails, the app starts again where it was. The new node needs free space for the volumes, and for its older copy if it still has one. After a move the old volumes are kept for at least 10 minutes and deleted once the app is healthy on its new node.

### Copies of apps
Every 15 minutes a node copies the volumes of its apps, and every other node with room downloads the newest copy. The containers are paused while the volumes are read, which took about 6 seconds for 300 MB in a test. Each node keeps one copy of an app and replaces it with the next one. `app status` shows where the copies are and how old they are.

A node uses at most 10 GB for copies. Change `backup_space_gb` in its `~/.undergrid/config-<PORT>.toml` and restart the agent. If the space runs out, apps with the most copies give up one first, and the only copy of an app is never deleted to make room.

If the node of an app is gone, start the app from its newest copy on another node. **Turn the old machine off first**, or the app runs twice. Changes since the copy are lost.
```
undergrid --node http://<NODE_IP>:7070 app recover <app> --to <hostname>
```
Without `--to`, a node that already has the copy is preferred. In the window, use "Move to" of the app, as for any other move. With 2 nodes this also removes the old one from the cluster, since nothing can change otherwise. If the old machine comes back, it stops the app but keeps its old volumes until you delete them with `docker volume rm`.

If a node cannot bring the data back, for example because of such old volumes, `app status` says why. After 10 minutes the app goes to another node with room, or pick one with `app move`.

`app remove` makes a last copy and deletes the volumes. With `--keep-volumes` they stay on the node instead. It asks first, `--yes` skips the question. Start a removed app again with its old settings and data, or with new settings from a folder
```
undergrid --node http://<NODE_IP>:7070 app start <app>
undergrid --node http://<NODE_IP>:7070 app deploy path/to/folder --data last
```
`--data fresh` starts empty, and refuses to start while the node still has older volumes of the app. It keeps the old copy, which is then called something like `pineventory@2026-12-30` in `app status`. Copies of removed apps use space until you delete them with `app forget <app>`. Machines that are off keep theirs, so run it again once they are on.

If two copies of an app in a row fail, the node waits 6 hours or until the next deploy before it pauses the app again.

Copies are not encrypted, so everyone with access to a node can read the data of all apps. After a change of the cluster token, removed apps can only be started with `app deploy --data last`.

#### Recovering automatically
Add this to `undergrid.toml` and deploy the app again, then it starts from its newest copy on another node once its node is gone for 10 minutes
```toml
auto_recover_minutes = 10
```
The minimum is 3. Changes since the copy are lost, so choose more than a reboot takes. `app status` shows when it starts, or why it cannot.

The setting cannot be added or lowered while the node of the app is offline.

So that it does not run twice, a node that does not reach the majority stops these apps one minute earlier, and starts them again once it does. If your home network fails for that long, they stop everywhere. A machine that wakes up from sleep can run them for a few more seconds, and one that boots without a network for about a minute. All nodes have to run a version that knows the setting.

Two nodes cannot tell whether the other one is off or only the connection between them is lost, so none of them stops its apps. The one that is left removes the other from the cluster and starts its apps, which **can run twice** until the connection is back. Then one of them stops and only keeps its volumes. A third node avoids this, and does not have to run apps itself. It still counts for a day after it was last online.

A node that was off or asleep since it last reached the other one does not take over, since its list of apps may be old. Nodes that still have old volumes of an app are left out. If no other node has room, the app waits for its old node.

With 5 or more nodes, apps can also run twice if several nodes were turned off one after another and then come back without reaching the rest.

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

Send it to any node on the network, it doesn't have to be the leader. Requests are forwarded for you.
```
undergrid --node http://<NODE_IP>:7070 submit path/to/test-job.toml
```

Then check on it
```
undergrid --node http://<NODE_IP>:7070 status <job_id>
```

## When a machine fails
A task whose node disappears is started again on another node, so tasks should be safe to run twice. An app waits until its node is back, or until it is [recovered](#copies-of-apps) from a copy.

The cluster needs a majority to work: with 3 nodes one may fail, with 2 nodes none. Nodes remember each other after a restart. If a machine is gone for good, tell one of the others
```
undergrid --node http://<NODE_IP>:7070 node remove <hostname>
```
Without a majority you can still see the nodes and apps, but not change them.

A node that is left alone and should only use `--bind 127.0.0.1` does not start while it remembers the others. If they are gone for good, delete `raft-<PORT>.json` in its `~/.undergrid` and start it again. Its jobs and apps are kept.

### Joining two clusters
Two nodes that both have jobs or apps from before do not join, since one side would lose them. To join anyway, choose the node whose jobs and apps you can lose, stop its agent, delete `jobs-<PORT>.bin` and `raft-<PORT>.json` in its `~/.undergrid`, and start it again. The volumes of its apps are kept.

## Architecture
Nodes talk to each other over gRPC, with the message and service definitions in `proto/undergrid.proto`.

A node reads the online machines from `tailscale status` and registers with every agent it finds there. Without Tailscale it advertises itself as `_undergrid._tcp.local.` over mDNS and browses for the same. Raft then decides who leads: followers send heartbeats with their latest resource snapshot, and a leader that stops hearing from a peer for ten seconds drops it from the cluster.

The leader owns every job and copies the job table to all nodes. A job is accepted once a majority has it, so it survives the loss of the leader. Every node also saves the table to `~/.undergrid`, so jobs are still there after all nodes restart. The status of the last 100 finished jobs is kept. A leader that cannot reach a majority steps down.

The leader walks the task graph each tick, hands the ready tasks to the DRF scheduler along with what each node has free after the tasks already placed there, and dispatches the resulting assignments. The scheduler orders tasks by their dominant resource share and places each one on the node it fits most tightly, so small tasks aren't starved by large ones and the cluster stays packed. Receiving nodes run the container through `docker run` and report stdout, stderr, and the exit code back to the leader, which advances the job until every task has finished or one has failed.

## Development
Start a few nodes on one machine, each on its own port
```
cargo run -p agent -- --port 7071 --bind 127.0.0.1
cargo run -p agent -- --port 7072 --bind 127.0.0.1
cargo run -p cli -- --node http://127.0.0.1:7071 app status
```

The tests need Docker, and the build needs `protobuf-compiler`
```
cargo test --workspace
```

| Crate | What's there |
|---|---|
| `agent` | Node agent: discovery, orchestrator, apps and the gRPC server |
| `cli` | Command line interface |
| `mesh` | Mesh transport layer, token and conversions to the messages in `proto` |
| `raft` | Raft consensus algorithm |
| `runtime` | Job execution |
| `scheduler` | Dominant resource fairness scheduler |
| `ui` | Window for the same things as `cli`, with egui |
