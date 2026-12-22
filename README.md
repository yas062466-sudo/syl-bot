# syl — Railway Discord Bot (v2)

Configured for Discord server **1526348383521083422** (made by **yas**).

## What's included
- **Low-latency core:** Write-through caches (`config`, `trusted`, `faq`, `afk`), single-pass `on_message` pipeline, batched XP flusher, `audit_reconcile` backoff (45s), API RTT `/ping`.
- **syl Components V2 Help Menu:** Interactive category dropdown matching your layout.
- **Persistent Status / Presence Manager:** `.status` / `/status` with auto-restore on restart (`playing`, `watching`, `listening`, `competing`, `tickets`, `clear`, `show`).
- **Full Command Pack:** Moderation (`ban`, `softban`, `unban`, `kick`, `mute`, `unmute`, `warn`, `warnings`, `unwarn`, `history`, `note`, `delcase`, `clearwarns`, `role`, `say`, `purge`, `lock`, `unlock`, `slowmode`), Security (`security`, `antinuke`, `antispam`, `antilink`, `antiraid`, `raidmode`, `whitelist`), Tickets (`claim`, `unclaim`, `add`, `remove`, `rename`, `/close`, `/ticket_state`, `/ticket_priority`, `/ticket_note`, `/ticket_queue`, `/ticket_dashboard`), Engagement (`start`, `gend`, `greroll`, `poll`, `afk`, `/rank`, `/leaderboard`), Fun (`8ball`, `roll 2d6`, `choose`, `rate`, `ship`, `wyr`, `topic`, `coinflip`), Admin (`infocards`, `reqcards`, `guidelines`, `testwelcome`, `set`, `settings`, `cleanup`, `sync`).

## Railway Deployment
1. Deploy this `railway-v3.zip`.
2. Add variables from `.env.example` (`DISCORD_TOKEN` required).
3. Attach a Railway Volume mounted at `/data` (SQLite WAL stored at `/data/esports.db`).
4. Run **one replica only**.
5. Enable **Server Members Intent** and **Message Content Intent** in the Discord Developer Portal.
6. Run `.sync` after deployment if slash commands need refreshing.
