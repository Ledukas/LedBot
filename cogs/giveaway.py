import discord
from discord.ext import commands
import random
import sqlite3
import json

import Functions
import logic

WINNERS_FILE = str(Functions.DATA_DIR / "winners.json")

class Giveaway(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

    @commands.command(
        name="giveaway", 
        description="Run a giveaway by fetching reactions from a specific message."
    )
    @commands.has_role("Moderator")
    async def giveaway(self, ctx,
                        message_id: str, 
                        channel: discord.TextChannel, 
                        guild_name: str = None, 
                        gp_required: int = None):
        
        try:
            with open(WINNERS_FILE, "r") as f:
                winners = json.load(f)
            print(f"Loaded winners: {winners}")
        except FileNotFoundError:
            winners = []
                
        conn = sqlite3.connect(Functions.DB_PATH)
        conn.execute("PRAGMA journal_mode=WAL")
        c = conn.cursor()
        try:
            guild_name, gp_required = logic.resolve_giveaway_args(guild_name, gp_required)

            # The latest week that was taken, not last Saturday by the
            # calendar: that column doesn't exist before the 2 AM run or
            # after a missed week.
            _, gp_column = await Functions.latest_snapshot_day()
            message_id = int(message_id)
            message = await channel.fetch_message(message_id)
            if not message.reactions:
                await ctx.send("That message has no reactions.")
                return
            reaction = message.reactions[0]
            users = [user async for user in reaction.users() if not user.bot]

            # If no guild specified, treat it as if both guilds are selected
            guild_names = [guild_name] if guild_name else list(logic.GUILD_NAMES)
            final_participants = []
            for guild in guild_names:
                filtered_users = []
                for user in users:
                    member = ctx.guild.get_member(user.id)
                    if member and any(role.name == guild for role in member.roles):
                        filtered_users.append(member)
                participant_ids = [member.id for member in filtered_users]
                
                members_table = logic.table_name(guild, 'members')
                query1 = f"SELECT * FROM {members_table} WHERE D_ID IN ({','.join(['?' for _ in participant_ids])})"
                c.execute(query1, participant_ids)
                members_results = c.fetchall()
                g_ids = [row[4] for row in members_results]
                gp_table = logic.table_name(guild, 'GP_gained')
                query2 = f"SELECT * FROM {gp_table} WHERE G_ID IN ({','.join(['?' for _ in g_ids])}) AND {gp_column} IS NOT NULL AND CAST({gp_column} AS INTEGER) >= ?"
                c.execute(query2, g_ids + [gp_required])
                gp_results = c.fetchall()
                for gp_row in gp_results:
                    g_id = gp_row[1]
                    member = next((m for m in members_results if m[4] == g_id), None)
                    if member:
                        discord_id = member[2]
                        participant = ctx.guild.get_member(discord_id)
                        if participant:
                            final_participants.append(participant)
                            
            # Someone with two qualifying characters, or one in each guild, was
            # added once per character and had that many chances.
            final_participants = logic.unique_by_id(final_participants)
            print(f"Final participants: {[p.name for p in final_participants]}")
            eligible_participants = logic.filter_eligible_participants(final_participants, winners)
            print(f"Eligible participants: {eligible_participants}")
            if not eligible_participants:
                await ctx.send("No eligible participants found.")
                return
            winner = random.choice(eligible_participants)
            winners.append(winner.id)
            with open(WINNERS_FILE, "w") as f:
                json.dump(winners, f)

            await ctx.send(f"🎉 Congratulations {winner.mention}, you are the winner of the giveaway! 🎉")
        except logic.GiveawayArgumentError as e:
            await ctx.send(str(e))
        except Exception as e:
            await ctx.send(f"An error occurred: {e}")
        finally:
            conn.close()

async def setup(bot: commands.Bot):
    await bot.add_cog(Giveaway(bot))
