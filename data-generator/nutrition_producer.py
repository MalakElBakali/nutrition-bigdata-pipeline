import time
import argparse
import random
import json
import os
from datetime import datetime, timezone
from kafka import KafkaProducer

# -----------------------------
# Config Kafka (Docker-friendly)
# -----------------------------
DEFAULT_KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DEFAULT_TOPIC = os.getenv("KAFKA_TOPIC", "nutrition_events")

# -----------------------------
# Domain knowledge (simulé)
# -----------------------------
MEAL_TYPES = ["breakfast", "lunch", "dinner", "snack"]

CITIES = ["Tanger", "Rabat", "Casablanca", "Fes", "Marrakech", "Agadir"]

ACTIVITY_LEVELS = ["low", "medium", "high"]
HEALTH_GOALS = ["lose_weight", "maintain", "gain_muscle"]

# Repas “templates” (macro approximations)
# calories, proteins, fats, carbs, sugars, fiber, sodium
MEAL_TEMPLATES = {
    "breakfast": [
        ("oats_milk_fruit", 450, 18, 12, 65, 18, 8, 500),
        ("eggs_bread",      520, 25, 22, 45,  6, 4, 700),
        ("pastry_coffee",   650, 10, 28, 85, 35, 2, 450),
    ],
    "lunch": [
        ("chicken_rice",    780, 45, 18, 95,  8, 6, 900),
        ("fish_salad",      620, 38, 20, 45,  6, 9, 750),
        ("burger_fries",   1100, 30, 55, 120, 18, 5, 1400),
    ],
    "dinner": [
        ("lentils_bread",   700, 32, 14, 105, 10, 12, 850),
        ("pasta_meat",      950, 40, 28, 120, 12, 6, 1100),
        ("pizza_soda",     1200, 28, 48, 140, 45, 4, 1600),
    ],
    "snack": [
        ("yogurt_nuts",     350, 16, 18, 30, 10, 3, 250),
        ("chips",           420,  6, 28, 38,  2, 2, 600),
        ("soda_candy",      500,  2,  5, 125, 75, 0, 120),
    ]
}

def compute_bmi(weight_kg: float, height_cm: float) -> float:
    h = height_cm / 100.0
    return round(weight_kg / (h * h), 2)

def age_group(age: int) -> str:
    if age < 18:
        return "under_18"
    if age <= 24:
        return "18_24"
    if age <= 34:
        return "25_34"
    if age <= 44:
        return "35_44"
    if age <= 54:
        return "45_54"
    return "55_plus"

def mk_profiles(n_users: int, seed: int):
    random.seed(seed)
    profiles = []
    for i in range(n_users):
        uid = f"U{1000+i}"
        age = random.randint(18, 55)
        gender = random.choice(["F", "M"])
        height = random.randint(155, 190)
        weight = random.randint(50, 110)
        bmi = compute_bmi(weight, height)
        act = random.choice(ACTIVITY_LEVELS)
        goal = random.choice(HEALTH_GOALS)
        city = random.choice(CITIES)

        profiles.append({
            "user_id": uid,
            "age": age,
            "gender": gender,
            "weight_kg": float(weight),
            "height_cm": float(height),
            "bmi": float(bmi),
            "activity_level": act,
            "health_goal": goal,
            "city": city,
        })
    return profiles

def mk_event(profile: dict, meal_type: str, anomaly_rate: float):
    # base template
    tpl_name, cal, prot, fat, carbs, sug, fib, sod = random.choice(MEAL_TEMPLATES[meal_type])

    # noise réaliste
    def jitter(x, pct=0.08):
        return int(round(x * (1 + random.uniform(-pct, pct))))

    calories = jitter(cal, 0.10)
    proteins = jitter(prot, 0.15)
    fats = jitter(fat, 0.15)
    carbs = jitter(carbs, 0.12)
    sugars = jitter(sug, 0.20)
    fiber = max(0, jitter(fib, 0.25))
    sodium = max(0, jitter(sod, 0.25))

    # inject anomalies (ex: soda + candy, gros excès)
    injected = None
    if random.random() < anomaly_rate:
        injected = random.choice(["excess_sugar", "excess_fat", "excess_calories"])
        if injected == "excess_sugar":
            sugars += random.randint(35, 90)
            carbs += random.randint(20, 70)
            calories += random.randint(150, 450)
        elif injected == "excess_fat":
            fats += random.randint(20, 60)
            calories += random.randint(200, 500)
        else:
            calories += random.randint(400, 900)
            carbs += random.randint(30, 120)
            fats += random.randint(10, 50)

    # flags (seuils “simples” pour démo)
    is_excess_calories = calories >= 1000
    is_excess_sugar = sugars >= 50
    is_excess_fat = fats >= 40

    now = datetime.now(timezone.utc)
    event = {
        "user_id": profile["user_id"],
        "age": profile["age"],
        "gender": profile["gender"],
        "meal_type": meal_type,
        "template": tpl_name,
        "calories": int(calories),
        "proteins": int(proteins),
        "fats": int(fats),
        "carbs": int(carbs),
        "sugars": int(sugars),
        "fiber": int(fiber),
        "sodium": int(sodium),
        "timestamp": now.isoformat(),  # utile pour Spark
        "hour": int(now.hour),
        "city": profile["city"],
        "is_excess_calories": bool(is_excess_calories),
        "is_excess_sugar": bool(is_excess_sugar),
        "is_excess_fat": bool(is_excess_fat),
        "anomaly": injected if injected else "none"
    }
    return event

def main():
    parser = argparse.ArgumentParser(description="Nutrition Kafka Producer (simulated)")
    parser.add_argument("--bootstrap", type=str, default=DEFAULT_KAFKA_SERVER, help="Kafka bootstrap servers")
    parser.add_argument("--topic", type=str, default=DEFAULT_TOPIC, help="Kafka topic name")
    parser.add_argument("--users", type=int, default=50, help="Number of simulated users")
    parser.add_argument("--rate", type=float, default=20.0, help="Messages per second")
    parser.add_argument("--duration", type=int, default=0, help="Duration in seconds (0=infinite)")
    parser.add_argument("--anomaly-rate", type=float, default=0.10, help="Probability of injecting an anomaly per event")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    args = parser.parse_args()

    sleep_time = 1.0 / args.rate if args.rate > 0 else 0
    start = time.time()
    end = start + args.duration if args.duration > 0 else float("inf")

    profiles = mk_profiles(args.users, args.seed)

    print("🥗 Nutrition Producer (simulated)")
    print(f"   🎯 Kafka: {args.bootstrap}")
    print(f"   🧵 Topic: {args.topic}")
    print(f"   👥 Users: {args.users}")
    print(f"   ⚙️  Rate : {args.rate} msg/sec")
    print(f"   ⚠️  Anom : {args.anomaly_rate*100:.1f}%")
    print(f"   ⏱️  Dur  : {'∞' if args.duration == 0 else str(args.duration)+'s'}")

    try:
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="1",
            linger_ms=5,
            retries=3
        )
    except Exception as e:
        print(f"❌ Impossible de se connecter à Kafka ({args.bootstrap})")
        print(f"❌ Erreur : {e}")
        return

    sent = 0
    counters = {"excess_calories": 0, "excess_sugar": 0, "excess_fat": 0, "anomaly": 0}

    try:
        while time.time() < end:
            sent += 1
            p = random.choice(profiles)
            meal = random.choice(MEAL_TYPES)
            ev = mk_event(p, meal, args.anomaly_rate)

            producer.send(args.topic, ev)

            # métriques
            if ev["is_excess_calories"]:
                counters["excess_calories"] += 1
            if ev["is_excess_sugar"]:
                counters["excess_sugar"] += 1
            if ev["is_excess_fat"]:
                counters["excess_fat"] += 1
            if ev["anomaly"] != "none":
                counters["anomaly"] += 1

            # logs (adaptés au débit)
            if args.rate <= 50:
                if sent % 10 == 0:
                    print(f"[{sent}] user={ev['user_id']} meal={ev['meal_type']} cal={ev['calories']} sugar={ev['sugars']} fat={ev['fats']} anomaly={ev['anomaly']}")
            else:
                if sent % 1000 == 0:
                    print(f"🚀 {sent} events sent... anomalies={counters['anomaly']}")

            time.sleep(sleep_time)

        print(f"✅ Fin. Total envoyé : {sent}")
        print("   Stats:", counters)

    except KeyboardInterrupt:
        print("\n🛑 Arrêt manuel.")
        print(f"   Total envoyé : {sent} | Stats: {counters}")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()
