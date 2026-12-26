הייייי

# Nova / Lavity Quest Menu (Live Sync Repo)

Shared private repository for co-developing the Animal Company Quest menu using **Antigravity** and **Claude Code**.

## Files
- `LAVITY_QUEST_menu.js` — Main Quest Frida menu script
- `NovaMenuSync.py` — Zero-dependency real-time 2-way Git Auto-Sync tool

## Run Live Sync (Itay / Claude Code)
```bash
python3 NovaMenuSync.py --cli --mode git --dir . --branch main --name Itay
```

## Run Live Sync (Antigravity / Windows)
Open `NovaMenuSync.exe` (or `python NovaMenuSync.py`), select this `shared_menu` folder, choose **Git Auto-Sync**, and click **Start Live Sync**.
