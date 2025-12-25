import streamlit as st
import happybase
import pandas as pd
import time
import os

st.set_page_config(page_title="NutriStream Live", page_icon="🥗", layout="wide")
st.title("🥗 NutriStream - Suivi nutritionnel en temps réel")
st.caption("Kafka → Spark Streaming (Scala) → HDFS/Impala + HBase → Dashboard")

# -------------------------------
# Connexion robuste HBase
# -------------------------------
def smart_connect(retries=3, delay=1):
    host = os.getenv("HBASE_HOST", "localhost")
    port = int(os.getenv("HBASE_PORT", "9090"))

    for i in range(retries):
        try:
            print(f"🔌 Connexion HBase {host}:{port} (Essai {i+1}/{retries})...")
            connection = happybase.Connection(host, port=port, autoconnect=False)
            connection.open()
            print("✅ Connexion HBase réussie")
            return connection
        except Exception as e:
            print(f"❌ Erreur HBase: {e}")
            if i < retries - 1:
                time.sleep(delay)
            else:
                st.error(f"⚠️ Impossible de joindre HBase `{host}:{port}`. Erreur: {e}")
                return None

# -------------------------------
# Lecture table
# -------------------------------
TABLE_NAME = os.getenv("HBASE_TABLE", "nutrition_realtime")

connection = smart_connect()
table = None

if connection:
    try:
        table = connection.table(TABLE_NAME)

        # -------------------------------
        # Récupération des données HBase
        # -------------------------------
        data = []
        for key, value in table.scan():
            # Décodage helper
            def getb(col, default=b""):
                return value.get(col, default)

            row = {
                "rowkey": key.decode("utf-8"),
                "user_id": getb(b"cf:user_id", b"").decode("utf-8"),
                "age": int(getb(b"cf:age", b"0").decode("utf-8")),
                "gender": getb(b"cf:gender", b"").decode("utf-8"),
                "meal_type": getb(b"cf:meal_type", b"").decode("utf-8"),
                "calories": int(getb(b"cf:calories", b"0").decode("utf-8")),
                "sugars": int(getb(b"cf:sugars", b"0").decode("utf-8")),
                "fats": int(getb(b"cf:fats", b"0").decode("utf-8")),
                "proteins": int(getb(b"cf:proteins", b"0").decode("utf-8")),
                "city": getb(b"cf:city", b"").decode("utf-8"),
                "timestamp": getb(b"cf:timestamp", b"").decode("utf-8"),
                "is_excess_calories": getb(b"cf:is_excess_calories", b"false").decode("utf-8").lower() == "true",
                "is_excess_sugar": getb(b"cf:is_excess_sugar", b"false").decode("utf-8").lower() == "true",
                "is_excess_fat": getb(b"cf:is_excess_fat", b"false").decode("utf-8").lower() == "true",
                "bmi": float(getb(b"cf:bmi", b"0").decode("utf-8") or 0),
                "health_goal": getb(b"cf:health_goal", b"").decode("utf-8"),
            }
            data.append(row)

        df = pd.DataFrame(data)

        # -------------------------------
        # Dashboard
        # -------------------------------
        if df.empty:
            st.info("En attente de données... Lance le Producer Scala et le job Spark Streaming.")
        else:
            # Normaliser timestamp (si possible)
            try:
                df["ts"] = pd.to_datetime(df["timestamp"], errors="coerce")
            except:
                df["ts"] = pd.NaT

            # Filtres
            st.sidebar.header("🎛️ Filtres")
            gender_filter = st.sidebar.multiselect("Genre", sorted([g for g in df["gender"].unique() if g]), default=None)
            meal_filter = st.sidebar.multiselect("Type de repas", sorted([m for m in df["meal_type"].unique() if m]), default=None)
            city_filter = st.sidebar.multiselect("Ville", sorted([c for c in df["city"].unique() if c]), default=None)

            filtered = df.copy()
            if gender_filter:
                filtered = filtered[filtered["gender"].isin(gender_filter)]
            if meal_filter:
                filtered = filtered[filtered["meal_type"].isin(meal_filter)]
            if city_filter:
                filtered = filtered[filtered["city"].isin(city_filter)]

            # Alertes = excès
            alerts = filtered[
                (filtered["is_excess_calories"]) |
                (filtered["is_excess_sugar"]) |
                (filtered["is_excess_fat"])
            ].copy()

            # KPI top
            col1, col2, col3, col4 = st.columns(4)
            col1.metric("🍽️ Événements reçus", len(filtered))
            col2.metric("⚠️ Alertes (excès)", len(alerts))
            col3.metric("🔥 Calories moyennes", f"{filtered['calories'].mean():.1f}")
            col4.metric("🍬 Sucres moyens", f"{filtered['sugars'].mean():.1f}")

            st.divider()

            # Layout 2 colonnes : graphiques / alertes
            c1, c2 = st.columns([2, 1])

            with c1:
                st.subheader("📊 Répartition des alertes")
                alert_counts = pd.Series({
                    "Excès calories": int(filtered["is_excess_calories"].sum()),
                    "Excès sucres": int(filtered["is_excess_sugar"].sum()),
                    "Excès lipides": int(filtered["is_excess_fat"].sum()),
                })
                st.bar_chart(alert_counts)

                st.subheader("📈 Calories par type de repas")
                by_meal = filtered.groupby("meal_type")["calories"].mean().sort_values(ascending=False)
                st.bar_chart(by_meal)

                st.subheader("🌍 Calories moyennes par ville")
                by_city = filtered.groupby("city")["calories"].mean().sort_values(ascending=False)
                st.bar_chart(by_city)

            with c2:
                st.subheader("🚨 Dernières alertes (prioritaires)")
                if alerts.empty:
                    st.success("✅ Aucun excès détecté pour l’instant.")
                else:
                    # Les plus récentes
                    if "ts" in alerts.columns:
                        alerts = alerts.sort_values(by="ts", ascending=False)
                    else:
                        alerts = alerts.sort_values(by="timestamp", ascending=False)

                    st.dataframe(
                        alerts[["user_id", "meal_type", "calories", "sugars", "fats", "city", "timestamp",
                                "is_excess_calories", "is_excess_sugar", "is_excess_fat"]].head(15),
                        hide_index=True,
                        use_container_width=True
                    )

                st.subheader("🧠 Profils (si BMI disponible)")
                prof = filtered[filtered["bmi"] > 0]
                if prof.empty:
                    st.info("BMI non disponible (ajoute-le via jointure Spark SQL avec profiles.csv).")
                else:
                    st.write("BMI moyen:", round(prof["bmi"].mean(), 2))
                    st.write("Objectifs santé:", prof["health_goal"].value_counts().head(5))

    except Exception as e:
        st.error(f"Erreur lecture HBase: {e}")
    finally:
        try:
            connection.close()
        except:
            pass

if st.button("Actualiser les données 🔄", type="primary"):
    st.rerun()
