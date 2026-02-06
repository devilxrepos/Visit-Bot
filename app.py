import asyncio
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import httpx
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import ConnectionFailure
from dotenv import load_dotenv
import os
from flask import Flask
import threading

# --- Constantes ---
app = Flask(__name__)
REGIONS = ["IND", "BD", "ME", "BR", "PK", "EUROPE","SG","VN"]
BATCH_SIZE = 105
CHECK_INTERVAL = 10  # en secondes
REFRESH_INTERVAL = 3 * 60 * 60  # 6 heures en secondes
TEMP_EXPIRE_LIMIT = 30 * 60  # 30 minutes

load_dotenv()
MONGO_URI = os.getenv("MONGO_URI")


JWT_SERVERS= [
"http://token.thug4ff.com/",
"http://token1.thug4ff.com/",
"http://token2.thug4ff.com/",
"http://token3.thug4ff.com/",
"http://token4.thug4ff.com/",
]


# --- Variables globales ---
client = None
db = None
token_state = {}
processing = {}

# --- Fonctions MongoDB ---
async def init_mongo():
    global client, db
    try:
        client = AsyncIOMotorClient(MONGO_URI)
        await client.admin.command("ping")
        db = client.get_database("spam_xpert")
        print("Connected to MongoDB successfully.")
    except ConnectionFailure as e:
        print(f"[ERREUR] Connection to MongoDB failed: {e}")
        raise


async def load_token_state():
    state_collection = db.get_collection("token_state")
    for region in REGIONS:
        file_path = Path(__file__).parent / f"data/{region.lower()}_data.json"
        account_count = 0
        if file_path.exists():
            try:
                with open(file_path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    account_count = len(data) if isinstance(data, list) else 0
            except:
                pass

        doc = await state_collection.find_one({"region": region})
        if not doc:
            initial_state = {
                "region": region,
                "success_count": 0,
                "last_token_update_time": None,
                "current_index": 0,
                "refresh_done": False,
                "refresh_count": 0,
                "account_count": account_count,
            }
            await state_collection.insert_one(initial_state)
            token_state[region] = initial_state
        else:
            last_update = doc.get("last_token_update_time")
            if isinstance(last_update, str):
                try:
                    last_update = datetime.fromisoformat(last_update)
                except:
                    last_update = None
            if last_update and last_update.tzinfo is None:
                last_update = last_update.replace(tzinfo=timezone.utc)

            token_state[region] = {
                "success_count": doc.get("success_count", 0),
                "last_token_update_time": last_update,
                "current_index": doc.get("current_index", 0),
                "refresh_done": doc.get("refresh_done", False),
                "refresh_count": doc.get("refresh_count", 0),
                "account_count": doc.get("account_count", account_count),
            }


async def save_token_state(region, updates):
    await db.get_collection("token_state").update_one(
        {"region": region}, {"$set": updates}
    )
    token_state[region].update(updates)


async def refresh_tokens(region, should_update_index=True):
    file_path = Path(__file__).parent / f"data/{region.lower()}_data.json"
    data = []
    account_count = 0
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)
            account_count = len(data) if isinstance(data, list) else 0
    except FileNotFoundError:
        print(f"[ERROR] File not found for {region}: {file_path}")
        return 0
    except json.JSONDecodeError as e:
        print(f"[ERROR] Invalid file {region}: {e}")
        return 0

    if not data:
        print(f"[{region}] No UID/password data found.")
        await save_token_state(region, {"account_count": account_count})
        return 0

    start_index = token_state[region]["current_index"]
    temp_col = db.get_collection(f"{region.lower()}_temp_tokens")
    await temp_col.delete_many({})

    token_docs = []
    tasks = []

    async def fetch_token(uid, password, jwt_server):
        url = f"{jwt_server}token?uid={uid}&password={password}"
        try:
            async with httpx.AsyncClient(timeout=15.0) as client_http:
                res = await client_http.get(url)
                res.raise_for_status()
                token = res.json().get("token")
                if token:
                    token_docs.append({
                        "uid": uid,
                        "token": token,
                        "timestamp": datetime.now(timezone.utc),  # ✅ UTC
                    })
        except Exception as e:
            print(f"[{region}] Error: {e}")

    for i in range(BATCH_SIZE):
        index = (start_index + i) % len(data)
        user_data = data[index]
        uid = user_data.get("uid")
        password = user_data.get("password")
        jwt_server = JWT_SERVERS[i % len(JWT_SERVERS)]
        if uid and password:
            tasks.append(fetch_token(uid, password, jwt_server))
        else:
            print(f"[{region}] Missing UID/password at index {index}.")

    await asyncio.gather(*tasks)

    refreshed_count = 0
    if token_docs:
        await temp_col.insert_many(token_docs)
        refreshed_count = len(token_docs)

    if refreshed_count > 0 and should_update_index:
        new_index = (start_index + BATCH_SIZE) % len(data)
        await save_token_state(
            region,
            {
                "current_index": new_index,
                "last_token_update_time": datetime.now(timezone.utc),  # ✅ UTC
                "refresh_count": refreshed_count,
                "account_count": account_count,
            },
        )
        print(
            f"[{region}] ✅ {refreshed_count} tokens generated. Index updated. ({account_count} accounts found)"
        )
    elif refreshed_count > 0:
        print(f"[{region}] 🔁 Same range reused. ({account_count} accounts found)")
        await save_token_state(region, {"account_count": account_count})
    else:
        print(f"[{region}] ❌ No tokens generated. ({account_count} accounts found)")
        await save_token_state(region, {"account_count": account_count})

    return refreshed_count


async def move_tokens(region):
    temp_col = db.get_collection(f"{region.lower()}_temp_tokens")
    main_col = db.get_collection(f"{region.lower()}_tokens")
    threshold_time = datetime.now(timezone.utc) - timedelta(seconds=TEMP_EXPIRE_LIMIT)

    tokens_to_move = await temp_col.find(
        {"timestamp": {"$gte": threshold_time}}
    ).to_list(None)
    if not tokens_to_move:
        print(f"[{region}] ❌ Aucun jeton à déplacer.")
        return False

    await main_col.delete_many({})
    await main_col.insert_many(
        [
            {
                "uid": t["uid"],
                "token": t["token"],
                "timestamp": datetime.now(timezone.utc),  # ✅ UTC
            }
            for t in tokens_to_move
        ]
    )
    await temp_col.delete_many({})
    await save_token_state(
        region,
        {
            "success_count": 0,
            "refresh_done": False,
            "last_token_update_time": datetime.now(timezone.utc),  # ✅ UTC
        },
    )
    print(f"[{region}] ✅ {len(tokens_to_move)} jetons déplacés.")
    return True


# --- Boucle principale ---
async def check_loop():
    now = datetime.now(timezone.utc)  # ✅ UTC
    await load_token_state()
    for region in REGIONS:
        if processing.get(region):
            continue
        processing[region] = True
        try:
            state = token_state[region]
            last_update_time = state.get("last_token_update_time")

            # Gestion des naive/aware datetimes
            if isinstance(last_update_time, str):
                last_update_time = datetime.fromisoformat(last_update_time)
                if last_update_time.tzinfo is None:
                    last_update_time = last_update_time.replace(tzinfo=timezone.utc)
            elif last_update_time is None:
                last_update_time = now - timedelta(seconds=REFRESH_INTERVAL + 1)
            elif last_update_time.tzinfo is None:
                last_update_time = last_update_time.replace(tzinfo=timezone.utc)

            time_since_last_update = (now - last_update_time).total_seconds()

            # Si pas de token, générer immédiatement
            main_col = db.get_collection(f"{region.lower()}_tokens")
            existing = await main_col.count_documents({})
            if existing == 0:
                print(f"[{region}] 🚨 No data Forced Generation...")
                refreshed = await refresh_tokens(region)
                if refreshed > 0:
                    await move_tokens(region)
                continue

            # Rafraîchissement automatique après 6h
            if time_since_last_update >= REFRESH_INTERVAL:
                print(f"[{region}] ⏰ 6 hours elapsed.Refreshing...")
                refreshed = await refresh_tokens(region)
                if refreshed > 0:
                    await move_tokens(region)
                await save_token_state(
                    region, {"last_token_update_time": datetime.now(timezone.utc)}  # ✅ UTC
                )
                await asyncio.sleep(5)  # éviter boucle trop rapide

        except Exception as err:
            print(f"[{region}] ❌ Error : {err}")
        finally:
            processing[region] = False


async def start_token_manager():
    try:
        await init_mongo()
        await load_token_state()
        print(f"Loop starting every {CHECK_INTERVAL}s...")
        while True:
            await check_loop()
            await asyncio.sleep(CHECK_INTERVAL)
    except Exception as e:
        print(f"[CRITIQUE] Erreor at Startup : {e}")


def start_async_loop():
    asyncio.run(start_token_manager())


if __name__ == "__main__":
    threading.Thread(target=start_async_loop, daemon=True).start()
    app.run(host="0.0.0.0", port=5000)
    bot.run(os.getenv("DISCORD_TOKEN"))
