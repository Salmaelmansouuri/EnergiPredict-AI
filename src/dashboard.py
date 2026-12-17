import pandas as pd,streamlit as st,plotly.express as px
from src.config import db
st.set_page_config(page_title='EnergiPredict AI',page_icon='⚡',layout='wide')
st.markdown('''<style>.stApp{background:#f4f7fb} [data-testid="stMetric"]{background:white;border:1px solid #dbe5f0;padding:18px;border-radius:12px} h1,h2,h3{color:#163650}</style>''',unsafe_allow_html=True)
st.title('⚡ EnergiPredict AI');st.caption('ENERGY INTELLIGENCE  /  Supervision et aide à la décision')
@st.cache_data(ttl=10)
def query(q):
    with db(reader=True) as c:return pd.read_sql_query(q,c)
if st.button('Actualiser les données'):st.cache_data.clear()
try:
    hourly=query('SELECT * FROM gold_hourly ORDER BY hour_ts');cube=query('SELECT * FROM gold_cube');live=query('SELECT * FROM live_readings ORDER BY received_at DESC LIMIT 5000');forecast=query('SELECT * FROM forecasts');metrics=query('SELECT * FROM model_metrics');catalog=query('SELECT * FROM catalog');quality=query('SELECT * FROM pipeline_metrics ORDER BY observed_at DESC LIMIT 100')
except Exception as e: st.error('Base indisponible : '+str(e));st.stop()
if hourly.empty:st.info('Lancer le DAG energipredict_lambda pour alimenter le dashboard.');st.stop()
dataset=st.sidebar.selectbox('Jeu de données',sorted(hourly.dataset.unique()));h=hourly[hourly.dataset==dataset];f=forecast[forecast.dataset==dataset];l=live[live.dataset==dataset];c=cube[cube.dataset==dataset];m=metrics[metrics.dataset==dataset]
all_meters=sorted(h.meter_id.unique());sel=st.sidebar.multiselect('Compteurs',all_meters,default=all_meters);h=h[h.meter_id.isin(sel)];l=l[l.meter_id.isin(sel)]
if h.empty:st.warning('Sélectionnez au moins un compteur.');st.stop()
series=h.groupby('hour_ts',as_index=False).agg(energy_kwh=('energy_kwh','sum'),readings=('readings','sum'))
cols=st.columns(4);cols[0].metric('Énergie historique',f'{h.energy_kwh.sum():,.0f} kWh');cols[1].metric('Pic individuel',f'{h.peak_kw.max():,.1f} kW');cols[2].metric('Compteurs',h.meter_id.nunique());cols[3].metric('Mesures CDC (échantillon)',len(l))
tabs=st.tabs(['Analyse métier','Prévision IA','Flux CDC','Catalogue'])
with tabs[0]:
    st.plotly_chart(px.line(series,x='hour_ts',y='energy_kwh',title='Énergie horaire (kWh)'),use_container_width=True)
    st.plotly_chart(px.bar(h.groupby('meter_id',as_index=False).energy_kwh.sum(),x='meter_id',y='energy_kwh',title='Énergie par compteur'),use_container_width=True)
    st.dataframe(c[c.meter_id.isin(sel)].sort_values('day',ascending=False).head(100),use_container_width=True)
with tabs[1]:
    if not f.empty:
        a=f.iloc[0];st.metric('Prévision réseau complet à H+1',f'{a.predicted_kwh:,.1f} kWh');st.caption(f'Heure cible (historique/rejeu) : {a.target_hour} · modèle : {a.model}')
        threshold=st.number_input('Seuil énergétique horaire (kWh)',min_value=0.,value=float(max(1,hourly.groupby('hour_ts').energy_kwh.sum().quantile(.95))))
        if a.predicted_kwh>threshold:st.warning('Risque de dépassement du seuil à la prochaine heure.')
    if not m.empty:st.dataframe(m,use_container_width=True);st.plotly_chart(px.bar(m,x='model',y='rmse',title='Comparaison RMSE (kWh)'),use_container_width=True)
    st.caption('Prévisions sur la chronologie source, non sur la date civile actuelle. Métriques produites par Spark MLlib.')
with tabs[2]:
    if not l.empty:st.plotly_chart(px.line(l.groupby('event_ts',as_index=False).kw.sum(),x='event_ts',y='kw',title='Puissance totale rejouée (kW)'),use_container_width=True);st.dataframe(l.head(50),use_container_width=True)
    else:st.info('Aucune mesure CDC reçue. Lancer le replay.')
    st.dataframe(quality,use_container_width=True);st.caption('Monitoring automatique à 5 s : Grafana, port 3000.')
with tabs[3]:st.dataframe(catalog,use_container_width=True)
