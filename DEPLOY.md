# Deploying LedBot on a Raspberry Pi

The bot runs in Docker on the Pi: `compose.yaml` builds the image from this repo on the Pi itself (arm64) and runs it as the container `ledbot`. The old systemd unit is kept for rollback (below).

## One-time setup

The Pi pulls the code with a read-only **deploy key**: it can read this one repository and nothing else, and can't push. Create it as the account the bot runs as, then add the public key under the repository's Settings → Deploy keys (or `gh repo deploy-key add <file> --repo Ledukas/LedBot` from a machine logged in to GitHub), leaving "Allow write access" off:

```bash
ssh-keygen -t ed25519 -N "" -C "LedBot Pi deploy key" -f ~/.ssh/github_ledbot
printf 'Host github.com\n    IdentityFile ~/.ssh/github_ledbot\n    IdentitiesOnly yes\n' >> ~/.ssh/config
ssh-keyscan -t ed25519 github.com >> ~/.ssh/known_hosts
ssh-keygen -lf ~/.ssh/known_hosts   # github.com must be SHA256:+DiY3wvvV6TuJJhbpZisF/zLDA0zPMSvHdkr4UvCOqU
cat ~/.ssh/github_ledbot.pub        # this is what goes into Deploy keys
```

The key has no passphrase so pulls need no one at the keyboard; if the Pi is lost, deleting the deploy key on GitHub is all it takes to cut it off. Then, with Docker and its Compose plugin installed and the account in the `docker` group:

```bash
git clone git@github.com:Ledukas/LedBot.git ~/LedBot
cd ~/LedBot
mkdir data    # before the first `up`: Docker would create it owned by root
```

Then place the two secret files in the repo root (never committed — see `.gitignore`):
- `.env` — see the variables listed in `CLAUDE.md`
- `service_account.json` — Google service account credentials for the boss-strategy sheet lookup

Both are mounted into the container as read-only **files**, never passed through Compose's `env_file:`/`environment:`: those land in the container's config, which `docker inspect` -- and so the Pi's read-only Docker API proxy for the dashboard -- shows to anyone who can read it. Keep them readable by the `ledbot` account (mode 600 is fine): the image runs as uid/gid 1000, the Pi's `ledbot` account (`UID`/`GID` build args in the `Dockerfile` if that ever differs).

The three welcome-channel ids in `.env` (`WELCOME_POST_CHANNEL_ID`, `WELCOME_INFO_CHANNEL_ID`, `ROLES_CHANNEL_ID`) are optional: without them the bot still starts, and the invite auto-link still links members and gives roles, but skips the welcome post and says so in the mod channel. Add them when updating an existing Pi.

The weekly report is posted as embeds, so the bot needs the **Embed Links** permission in the mod channel (and wherever `!gp_audit`, `!conflicts`, `!sync_counters` or `!weekly_report` are used). Without it the bot posts a line saying so instead of the report.

Start it:

```bash
docker compose up -d --build
```

### Where things live

- **`data/`** holds `DatabaseLedBot.db` (with its `-wal`/`-shm` files), `Backups/` and `winners.json`. It is mounted as a directory, not the `.db` file alone: SQLite's journal files must sit beside the database on the same mount, or a crash can lose committed data. The image sets `LEDBOT_DATA_DIR=/data` so the bot looks there; without that variable (tests, a run from a checkout) the paths are the repo root as before.
- **The code** is baked into the image, so a change needs a rebuild (`--build`), not just a restart. The image's `/app` is read-only to the bot.
- **The timezone** comes from the Pi: `/etc/localtime` is mounted read-only. The weekly job runs at 2 AM **local** time and names its columns by the local date, so make sure the Pi's timezone is right (`timedatectl`); without the mount the container would run on UTC.

**Why the bot waits for the clock:** the Pi has no clock battery, so after a boot its clock can be hours out until NTP syncs. The invite auto-link times invites in wall-clock seconds, and an invite recorded on a wrong clock would look hours old and expire at once when the clock corrects; the weekly 2 AM job is exposed to the same jump. Docker starts the container at boot whatever the clock says, so the bot checks for itself before connecting: `adjtimex()` (a read-only call that works in a container) reports whether an NTP client has synced the clock -- the same signal `systemd-time-wait-sync` waits for. Until then it logs "waiting for the clock to be synchronized" and the health check stays red. After a boot with **no network** it keeps waiting rather than starting, which is fine, since it can't do anything offline anyway. This keeps the wait with the bot rather than holding back the whole Docker daemon (and every other container) behind `time-sync.target`.

## Everyday operations

```bash
cd ~/LedBot

# Status, health and logs
docker compose ps
docker compose logs -f

# Update to the latest main
git pull --ff-only && docker compose up -d --build
```

A restart is safe at any time. A week that's already taken isn't run again, and retries keep their schedule (it's kept in the database, not in memory). The one moment to avoid is the Saturday run itself, normally about a minute from 2 AM: interrupting it loses nothing -- it writes in one transaction -- but the report waits for the next start and a retry.

After editing `.env` or `service_account.json`, recreate the container (`docker compose up -d --force-recreate`): a file mount pins the file it started with, and most editors replace the file rather than writing into it.

Only one copy of the bot may ever run: they share the Discord token, so a second copy (an old Pi, a test run on a PC, the old systemd unit) would answer every command twice and write its own snapshots.

## Health endpoint

The bot answers `GET /health` on port 8090 with JSON: 200 when it can do its job, 503 when Discord has been unreachable for over two minutes or a background loop has stopped. A failed weekly run or Firebase errors show in the fields (`weekly`, `errors_24h`, `last_error`) but don't make it 503. Field details are in `CLAUDE.md`.

Only the dashboard PC (`HEALTH_ALLOWED_IPS`, default `192.168.68.111`) and the container's own loopback get an answer; everyone else gets 403. Compose publishes the port on the Pi's cable address only, and Docker keeps the caller's address, so the allow-list sees the PC as itself. From the PC:

```bash
curl http://192.168.68.120:8090/health
```

`compose.yaml` fixes the port at 8090, so leave `HEALTH_PORT` unset. The error count is in memory and starts again at 0 after a restart.

Compose's health check calls the same URL from inside the container every 30 s; it is the container's health (`docker compose ps`), which the dashboard shows. After a start the bot answers 503 until it has connected and started its loops -- usually seconds, longer after a boot while it waits for the clock, or if it first posts a notice about an interrupted weekly run -- which the check's two-minute `start_period` covers.

## Rollback to systemd

`systemd/ledbot.service` still runs the bot from a venv, reading the same `data/` directory. It is installed on the Pi but disabled. To switch back:

```bash
cd ~/LedBot
docker compose down
python3 -m venv venv && venv/bin/pip install -r requirements.txt   # if the venv is missing or requirements.txt changed
sudo systemctl enable --now ledbot.service
```

Never both at once (see above). To install the unit from scratch: edit the `User=pi` and `/home/pi/LedBot` placeholders in `systemd/ledbot.service`, then

```bash
sudo cp systemd/ledbot.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable systemd-time-wait-sync   # makes time-sync.target, which the unit waits for, actually wait for NTP
```

## Backups

The database only changes once a week (the Saturday 2 AM local-time GP job), so backups are triggered from inside that same job rather than on a separate always-on schedule — `run_weekly_gp()` calls `scripts/backup_db.run_backup()` right after committing that week's data and posts a confirmation (or failure) to the mod channel, no SSH needed to check. A mod can also trigger an on-demand backup any time via the `!backup` Discord command.

Backups land in `data/Backups/` as timestamped `.db` snapshots; the weekly ones (`DatabaseLedBot_…`) keep the most recent 5, about five weeks (`--retention` changes that for a run by hand); `!backup` and the safety backup before a `!relink` are named `DatabaseLedBot-manual_…` and keep their own most recent 5, so a burst of relinks can't push weekly history out. It's also runnable by hand: `docker compose exec ledbot python scripts/backup_db.py`.

These copies share the Pi's SD card with the database, so a dead card takes both. The home PC pulls them every Saturday at 10:00 and keeps its own 5 + 5 (`pi-backup` in the `Operating System` project; see its `Docs/network-notes.md`). To restore onto a fresh card: set up as above, copy `.env` and `service_account.json` from the PC, and put the newest snapshot in place as `data/DatabaseLedBot.db` before the first `docker compose up`.
