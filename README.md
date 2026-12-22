# syl — Railway Discord Bot (v3 Fixed)

Powered by yas. Configured for server **1526348383521083422** and owner/manager **1287071899737919549**.

## Fixes in v3
- Fixed `cfg` / `_CFG_CACHE` mismatches to use `config` and `_CONFIG_CACHE`.
- Fixed `ticket_release` (`i.channel.id`) and `on_app_command_error`.
- Added 1-strike bot-add protection in `on_member_join` (bans unauthorized bot, strips inviter roles, bans inviter) + `.allowbot <bot_id>`.
- Added `ban` mode to `/security configure` and `Powered by yas` branding.
- Registered `.infocards` command decorator.
