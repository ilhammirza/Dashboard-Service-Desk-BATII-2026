# app.py
import os
import requests
from flask import Flask, render_template, jsonify, request, Response
from pymongo import MongoClient
from datetime import datetime, timedelta
from collections import defaultdict
import statistics
import csv
import io
import pymssql
from dotenv import load_dotenv

load_dotenv()

app = Flask(__name__)

# ============================================================
# KONFIGURASI DUAL DATABASE
# ============================================================

# MongoDB (Data Historis: s.d. 31 Juli 2026)
MONGO_URI = os.getenv('MONGO_URI', 'mongodb://localhost:27017/')
CLIENT = MongoClient(MONGO_URI)
DB = CLIENT['dashboard_monitoring_layanan_tik_db']
COLLECTION = DB['tickets']

# SQL Server (Data Agregat: Mulai 1 Agustus 2026)
MSSQL_CONFIG = {
    'server': os.getenv('MSSQL_HOST', 'localhost'),
    'port': int(os.getenv('MSSQL_PORT', 1433)),
    'user': os.getenv('MSSQL_USER', 'sa'),
    'password': os.getenv('MSSQL_PASSWORD', ''),
    'database': os.getenv('MSSQL_DATABASE', 'BATII'),
    'tds_version': '7.4',
    'charset': 'UTF-8'
}

# Prefix tabel mentah (TOSCHAT_TICKETS_2026, dll). Isi '[NamaDatabase].[BATII]' jika beda database dengan MSSQL_DATABASE.
MSSQL_RAW_PREFIX = os.getenv('MSSQL_RAW_PREFIX', '[BATII]')


def _to_date(value):
    # Hari dihitung dari created_date (Senin=0) agar tidak bergantung pada setting DATEFIRST SQL Server
    if isinstance(value, datetime):
        return value.date()
    if hasattr(value, 'weekday'):
        return value
    return datetime.strptime(str(value)[:10], '%Y-%m-%d').date()

# ============================================================
# FUNGSI UNTUK MENGAMBIL DATA AGREGAT DARI SQL SERVER
# ============================================================

def get_mssql_aggregated_metrics(start_dt, end_dt):
    """
    Mengambil data agregat dari SQL Server (tabel 101-116)
    dan menyusunnya menjadi struktur metrik yang kompatibel dengan frontend.
    ✨ UPDATE: Assigned dan Unassigned untuk CHAT sekarang menggunakan Tabel 110 dan 111.
    """
    metrics = {
        "chat": {
            "total": 0, "resolved": 0, "assigned": 0, "missed": 0,
            "sla_ok_count": 0, "sla_breach_count": 0, "sla_met_pct": 0,
            "warning": 0, "feedback": [0,0,0,0,0], "types": [0,0,0],
            "avgAns": "0s", "csat_percentage": 0.0, "responseDist": [0, 0, 0],
            "volume": {"hour": {}, "day": {}, "month": {}},
            "avg_median": {'hour': {'avg': [0]*24, 'median': [0]*24}, 'day': {'avg': [0]*7, 'median': [0]*7}, 'month': {'avg': [0]*12, 'median': [0]*12}}
        },
        "email": {
            "total": 0, "resolved": 0, "assigned": 0, "missed": 0,
            "sla_ok_count": 0, "sla_breach_count": 0, "sla_met_pct": 0,
            "warning": 0, "feedback": [0,0,0,0,0], "types": [0,0,0],
            "avgAns": "0s", "csat_percentage": 0.0,
            "volume": {"hour": {}, "day": {}, "month": {}},
            "avg_median": {'hour': {'avg': [0]*24, 'median': [0]*24}, 'day': {'avg': [0]*7, 'median': [0]*7}, 'month': {'avg': [0]*12, 'median': [0]*12}}
        }
    }

    query_start_str = start_dt.strftime('%Y-%m-%d')
    query_end_str = end_dt.strftime('%Y-%m-%d')

    connection = None
    try:
        connection = pymssql.connect(**MSSQL_CONFIG)
        cursor = connection.cursor(as_dict=True)

        # ===== 1. QUERY DATA DASAR =====
        cursor.execute("SELECT SUM(total_tickets) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_101_TOTAL_TICKET] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        total_tickets = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_resolved) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_102_TOTAL_RESOLVED] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        total_resolved = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_fulfilled) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_103_SLA_FULFILLED] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        sla_fulfilled = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_warning) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_104_SLA_WARNING] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        sla_warning = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_tickets) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_106_SLA_STATUS] WHERE created_date >= %s AND created_date <= %s AND sla_status = 'Breach'", (query_start_str, query_end_str))
        sla_breach = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT ticket_type_name, SUM(total_tickets) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_105_TICKET_TYPE] WHERE created_date >= %s AND created_date <= %s GROUP BY ticket_type_name", (query_start_str, query_end_str))
        ticket_types = {row['ticket_type_name']: int(row['total'] or 0) for row in cursor.fetchall()}

        cursor.execute("SELECT SUM(total_chat) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_109_TOTAL_CHAT] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        total_chat = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_response_seconds) AS total_sec, SUM(total_responded) AS total_cnt, AVG(avg_response_seconds) AS avg_resp FROM [TOSCHAT].[PUSILKI_TOSCHAT_112_AVG_RESPONSE] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        row = cursor.fetchone()
        if row['total_cnt']:
            avg_response_seconds = float(row['total_sec'] or 0) / float(row['total_cnt'])
        else:
            avg_response_seconds = float(row['avg_resp'] or 0)

        # ✨ PERBAIKAN: Assigned dan Unassigned (Missed) untuk CHAT menggunakan Tabel 110 dan 111
        cursor.execute("SELECT SUM(total_assigned) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_110_ASSIGNED] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        chat_assigned = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_unassigned) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_111_UNASSIGNED] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        chat_missed = int(cursor.fetchone()['total'] or 0)

        # Resolved untuk Chat tetap diambil dari 113_STATUS_CHAT
        cursor.execute("SELECT SUM(total_resolved) as resolved FROM [TOSCHAT].[PUSILKI_TOSCHAT_113_STATUS_CHAT] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        chat_resolved = int(cursor.fetchone()['resolved'] or 0)

        # Query Volume
        cursor.execute("SELECT hour_no, SUM(total_ticket) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_108_VOLUME_TICKET] WHERE created_date >= %s AND created_date <= %s GROUP BY hour_no", (query_start_str, query_end_str))
        volume_hourly = {int(row['hour_no']): int(row['total'] or 0) for row in cursor.fetchall()}
        
        cursor.execute("SELECT created_date, SUM(total_ticket) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_108_VOLUME_TICKET] WHERE created_date >= %s AND created_date <= %s GROUP BY created_date", (query_start_str, query_end_str))
        volume_daily = defaultdict(int)
        for row in cursor.fetchall():
            volume_daily[_to_date(row['created_date']).weekday()] += int(row['total'] or 0)
        
        cursor.execute("SELECT year_no, month_no, SUM(total_ticket) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_108_VOLUME_TICKET] WHERE created_date >= %s AND created_date <= %s GROUP BY year_no, month_no", (query_start_str, query_end_str))
        volume_monthly_by_year = defaultdict(lambda: [0]*12)
        for row in cursor.fetchall():
            volume_monthly_by_year[str(int(row['year_no']))][int(row['month_no']) - 1] = int(row['total'] or 0)
        
        cursor.execute("SELECT hour_no, SUM(total_chat) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_116_VOLUME_CHAT] WHERE created_date >= %s AND created_date <= %s GROUP BY hour_no", (query_start_str, query_end_str))
        volume_chat_hourly = {int(row['hour_no']): int(row['total'] or 0) for row in cursor.fetchall()}
        
        cursor.execute("SELECT created_date, SUM(total_chat) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_116_VOLUME_CHAT] WHERE created_date >= %s AND created_date <= %s GROUP BY created_date", (query_start_str, query_end_str))
        volume_chat_daily = defaultdict(int)
        for row in cursor.fetchall():
            volume_chat_daily[_to_date(row['created_date']).weekday()] += int(row['total'] or 0)
        
        cursor.execute("SELECT year_no, month_no, SUM(total_chat) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_116_VOLUME_CHAT] WHERE created_date >= %s AND created_date <= %s GROUP BY year_no, month_no", (query_start_str, query_end_str))
        volume_chat_monthly_by_year = defaultdict(lambda: [0]*12)
        for row in cursor.fetchall():
            volume_chat_monthly_by_year[str(int(row['year_no']))][int(row['month_no']) - 1] = int(row['total'] or 0)

        cursor.execute("SELECT response_time_category, SUM(total_chat) as total FROM [TOSCHAT].[PUSILKI_TOSCHAT_114_RESPONSE_TIME] WHERE created_date >= %s AND created_date <= %s GROUP BY response_time_category", (query_start_str, query_end_str))
        resp_dist = [0, 0, 0]
        for row in cursor.fetchall():
            cat = str(row['response_time_category']).strip().lower()
            total = int(row['total'] or 0)
            if '<30' in cat: resp_dist[0] += total
            elif '>2' in cat: resp_dist[2] += total
            elif '30s' in cat or '2m' in cat or '2 menit' in cat: resp_dist[1] += total
            else: resp_dist[2] += total

        cursor.execute("SELECT SUM(positif) AS positif, SUM(total_dinilai) AS dinilai FROM [TOSCHAT].[PUSILKI_TOSCHAT_107_SATISFACTION] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        row = cursor.fetchone()
        chat_csat_positif, chat_csat_dinilai = int(row['positif'] or 0), int(row['dinilai'] or 0)
        chat_csat_pct = round(100.0 * chat_csat_positif / chat_csat_dinilai, 2) if chat_csat_dinilai else 0.0

        cursor.execute("SELECT SUM(positif) AS positif, SUM(total_dinilai) AS dinilai FROM [TOSCHAT].[PUSILKI_TOSCHAT_115_CSAT] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        row = cursor.fetchone()
        ticket_csat_positif, ticket_csat_dinilai = int(row['positif'] or 0), int(row['dinilai'] or 0)
        ticket_csat_pct = round(100.0 * ticket_csat_positif / ticket_csat_dinilai, 2) if ticket_csat_dinilai else 0.0

        # ===== 2. HITUNG AVG & MEDIAN DARI DATA DETAIL PER TANGGAL =====
        # --- TICKET (Tabel 108) ---
        cursor.execute("SELECT created_date, hour_no, weekday_no, month_no, total_ticket FROM [TOSCHAT].[PUSILKI_TOSCHAT_108_VOLUME_TICKET] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        ticket_hourly_per_date = defaultdict(list)
        ticket_daily_per_date = defaultdict(lambda: defaultdict(int))
        ticket_monthly_per_date = defaultdict(lambda: defaultdict(int))
        for row in cursor.fetchall():
            date_str = row['created_date'].strftime('%Y-%m-%d') if hasattr(row['created_date'], 'strftime') else str(row['created_date'])
            hour = int(row['hour_no']) if row['hour_no'] is not None else 0
            weekday = _to_date(row['created_date']).weekday()
            month = (int(row['month_no']) - 1) if row['month_no'] is not None else 0
            total = int(row['total_ticket'] or 0)
            ticket_hourly_per_date[hour].append(total)
            ticket_daily_per_date[date_str][weekday] += total
            ticket_monthly_per_date[date_str[:7]][month] += total

        email_hourly_avg, email_hourly_median = [0.0]*24, [0]*24
        for hour in range(24):
            values = ticket_hourly_per_date.get(hour, [])
            if values:
                email_hourly_avg[hour] = round(sum(values) / len(values), 2)
                email_hourly_median[hour] = round(statistics.median(values), 2)

        ticket_daily_by_weekday = defaultdict(list)
        for date_str, weekdays in ticket_daily_per_date.items():
            for weekday, total in weekdays.items(): ticket_daily_by_weekday[weekday].append(total)
        email_daily_avg, email_daily_median = [0.0]*7, [0]*7
        for weekday in range(7):
            values = ticket_daily_by_weekday.get(weekday, [])
            if values:
                email_daily_avg[weekday] = round(sum(values) / len(values), 2)
                email_daily_median[weekday] = round(statistics.median(values), 2)

        ticket_monthly_by_month = defaultdict(list)
        for month_str, months in ticket_monthly_per_date.items():
            for month, total in months.items(): ticket_monthly_by_month[month].append(total)
        email_monthly_avg, email_monthly_median = [0.0]*12, [0]*12
        for month in range(12):
            values = ticket_monthly_by_month.get(month, [])
            if values:
                email_monthly_avg[month] = round(sum(values) / len(values), 2)
                email_monthly_median[month] = round(statistics.median(values), 2)

        # --- CHAT (Tabel 116) ---
        cursor.execute("SELECT created_date, hour_no, weekday_no, month_no, total_chat FROM [TOSCHAT].[PUSILKI_TOSCHAT_116_VOLUME_CHAT] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        chat_hourly_per_date = defaultdict(list)
        chat_daily_per_date = defaultdict(lambda: defaultdict(int))
        chat_monthly_per_date = defaultdict(lambda: defaultdict(int))
        for row in cursor.fetchall():
            date_str = row['created_date'].strftime('%Y-%m-%d') if hasattr(row['created_date'], 'strftime') else str(row['created_date'])
            hour = int(row['hour_no']) if row['hour_no'] is not None else 0
            weekday = _to_date(row['created_date']).weekday()
            month = (int(row['month_no']) - 1) if row['month_no'] is not None else 0
            total = int(row['total_chat'] or 0)
            chat_hourly_per_date[hour].append(total)
            chat_daily_per_date[date_str][weekday] += total
            chat_monthly_per_date[date_str[:7]][month] += total

        chat_hourly_avg, chat_hourly_median = [0.0]*24, [0]*24
        for hour in range(24):
            values = chat_hourly_per_date.get(hour, [])
            if values:
                chat_hourly_avg[hour] = round(sum(values) / len(values), 2)
                chat_hourly_median[hour] = round(statistics.median(values), 2)

        chat_daily_by_weekday = defaultdict(list)
        for date_str, weekdays in chat_daily_per_date.items():
            for weekday, total in weekdays.items(): chat_daily_by_weekday[weekday].append(total)
        chat_daily_avg, chat_daily_median = [0.0]*7, [0]*7
        for weekday in range(7):
            values = chat_daily_by_weekday.get(weekday, [])
            if values:
                chat_daily_avg[weekday] = round(sum(values) / len(values), 2)
                chat_daily_median[weekday] = round(statistics.median(values), 2)

        chat_monthly_by_month = defaultdict(list)
        for month_str, months in chat_monthly_per_date.items():
            for month, total in months.items(): chat_monthly_by_month[month].append(total)
        chat_monthly_avg, chat_monthly_median = [0.0]*12, [0]*12
        for month in range(12):
            values = chat_monthly_by_month.get(month, [])
            if values:
                chat_monthly_avg[month] = round(sum(values) / len(values), 2)
                chat_monthly_median[month] = round(statistics.median(values), 2)

        # ===== 3. SUSUN METRIK AKHIR =====
        chat_volume_hour = {str(start_dt.year): [0]*24}
        for hour, count in volume_chat_hourly.items():
            if 0 <= hour < 24: chat_volume_hour[str(start_dt.year)][hour] = count
        
        chat_volume_day = {str(start_dt.year): [0]*7}
        for day, count in volume_chat_daily.items():
            if 0 <= day < 7: chat_volume_day[str(start_dt.year)][day] = count
        
        chat_volume_month = dict(volume_chat_monthly_by_year) if volume_chat_monthly_by_year else {str(start_dt.year): [0]*12}
        
        metrics["chat"] = {
            "total": total_chat, 
            "resolved": chat_resolved, 
            "assigned": chat_assigned,   # ✨ SEKARANG DARI TABEL 110
            "missed": chat_missed,       # ✨ SEKARANG DARI TABEL 111 (UNASSIGNED)
            "sla_ok_count": 0, "sla_breach_count": 0, "sla_met_pct": 0, "warning": 0,
            "feedback": [0, 0, 0, 0, 0], "types": [0, 0, 0],
            "avgAns": f"{int(avg_response_seconds)}s", "csat_percentage": chat_csat_pct, "responseDist": resp_dist,
            "csat_positif": chat_csat_positif, "csat_dinilai": chat_csat_dinilai,
            "volume": {"hour": chat_volume_hour, "day": chat_volume_day, "month": chat_volume_month},
            "avg_median": {
                'hour': {'avg': chat_hourly_avg, 'median': chat_hourly_median},
                'day': {'avg': chat_daily_avg, 'median': chat_daily_median},
                'month': {'avg': chat_monthly_avg, 'median': chat_monthly_median}
            }
        }
        
        email_total = total_tickets
        email_volume_hour = {str(start_dt.year): [0]*24}
        for hour, count in volume_hourly.items():
            if 0 <= hour < 24: email_volume_hour[str(start_dt.year)][hour] = count
        
        email_volume_day = {str(start_dt.year): [0]*7}
        for day, count in volume_daily.items():
            if 0 <= day < 7: email_volume_day[str(start_dt.year)][day] = count
        
        email_volume_month = dict(volume_monthly_by_year) if volume_monthly_by_year else {str(start_dt.year): [0]*12}
        
        sla_total = sla_fulfilled + sla_breach
        sla_pct = round((sla_fulfilled / sla_total) * 100, 1) if sla_total > 0 else 0

        metrics["email"] = {
            "total": email_total, 
            "resolved": total_resolved, 
            "assigned": 0, # Tidak ada tabel agregat khusus untuk Ticket Assigned (110/111 dikonfirmasi untuk Chat)
            "missed": 0,   # Tidak ada tabel agregat khusus untuk Ticket Unassigned
            "sla_ok_count": sla_fulfilled, 
            "sla_breach_count": sla_breach, 
            "sla_met_pct": sla_pct, 
            "warning": sla_warning,
            "feedback": [0, 0, 0, 0, 0], 
            "types": [ticket_types.get('Service', 0), ticket_types.get('Incident', 0), ticket_types.get('Change', 0)],
            "avgAns": "0s", 
            "csat_percentage": ticket_csat_pct,
            "csat_positif": ticket_csat_positif, 
            "csat_dinilai": ticket_csat_dinilai,
            "volume": {"hour": email_volume_hour, "day": email_volume_day, "month": email_volume_month},
            "avg_median": {
                'hour': {'avg': email_hourly_avg, 'median': email_hourly_median},
                'day': {'avg': email_daily_avg, 'median': email_daily_median},
                'month': {'avg': email_monthly_avg, 'median': email_monthly_median}
            }
        }
        
        return metrics
        
    except Exception as e:
        print(f"❌ ERROR fetching aggregated metrics from SQL Server: {e}")
        return metrics
    finally:
        if connection:
            connection.close()
# ============================================================
# FUNGSI UNTUK MENGGABUNGKAN METRIK MONGODB + SQL SERVER
# ============================================================

def merge_avg_median(mongo_am, mssql_am, mongo_weight, mssql_weight):
    """
    Menggabungkan avg_median dari MongoDB dan SQL Server.
    Jika salah satu kosong, pakai yang ada. Jika keduanya ada, hitung rata-rata tertimbang.
    """
    result = {
        'hour': {'avg': [0.0]*24, 'median': [0]*24},
        'day': {'avg': [0.0]*7, 'median': [0]*7},
        'month': {'avg': [0.0]*12, 'median': [0]*12}
    }

    # Cek apakah ada data yang valid (bukan semua nol)
    mongo_has_data = any(any(v != 0 for v in mongo_am.get(gran, {}).get('avg', [])) for gran in ['hour', 'day', 'month'])
    mssql_has_data = any(any(v != 0 for v in mssql_am.get(gran, {}).get('avg', [])) for gran in ['hour', 'day', 'month'])

    if mongo_has_data and not mssql_has_data:
        return mongo_am
    if mssql_has_data and not mongo_has_data:
        return mssql_am
    if not mongo_has_data and not mssql_has_data:
        return result

    # Jika keduanya ada, hitung rata-rata tertimbang berdasarkan jumlah tiket
    total_weight = mongo_weight + mssql_weight
    if total_weight == 0:
        return mongo_am

    mongo_ratio = mongo_weight / total_weight
    mssql_ratio = mssql_weight / total_weight

    for gran in ['hour', 'day', 'month']:
        size = 24 if gran == 'hour' else (7 if gran == 'day' else 12)

        m_avg = mongo_am.get(gran, {}).get('avg', [0.0]*size)
        s_avg = mssql_am.get(gran, {}).get('avg', [0.0]*size)
        m_med = mongo_am.get(gran, {}).get('median', [0]*size)
        s_med = mssql_am.get(gran, {}).get('median', [0]*size)

        # Pastikan panjang array sesuai
        m_avg = (m_avg + [0.0]*size)[:size]
        s_avg = (s_avg + [0.0]*size)[:size]
        m_med = (m_med + [0]*size)[:size]
        s_med = (s_med + [0]*size)[:size]

        result[gran]['avg'] = [round(m_avg[i] * mongo_ratio + s_avg[i] * mssql_ratio, 2) for i in range(size)]
        result[gran]['median'] = [round(m_med[i] * mongo_ratio + s_med[i] * mssql_ratio, 2) for i in range(size)]

    return result


def merge_mongo_and_mssql_metrics(mongo_metrics, mssql_metrics):
    merged = {}
    for channel in ['chat', 'email']:
        m = mongo_metrics.get(channel, {})
        s = mssql_metrics.get(channel, {})

        total = m.get('total', 0) + s.get('total', 0)
        resolved = m.get('resolved', 0) + s.get('resolved', 0)
        assigned = m.get('assigned', 0) + s.get('assigned', 0)
        missed = m.get('missed', 0) + s.get('missed', 0)
        sla_ok = m.get('sla_ok_count', 0) + s.get('sla_ok_count', 0)
        sla_breach = m.get('sla_breach_count', 0) + s.get('sla_breach_count', 0)
        warning = m.get('warning', 0) + s.get('warning', 0)

        sla_total = sla_ok + sla_breach
        sla_pct = round((sla_ok / sla_total) * 100, 1) if sla_total > 0 else 0

        feedback_m = m.get('feedback', [0,0,0,0,0])
        feedback_s = s.get('feedback', [0,0,0,0,0])
        feedback = [feedback_m[i] + feedback_s[i] for i in range(5)]

        types_m = m.get('types', [0,0,0])
        types_s = s.get('types', [0,0,0])
        types = [types_m[i] + types_s[i] for i in range(3)]

        volume_m = m.get('volume', {})
        volume_s = s.get('volume', {})
        volume_merged = {}
        for gran in ['hour', 'day', 'month']:
            volume_merged[gran] = {}
            years = set(list(volume_m.get(gran, {}).keys()) + list(volume_s.get(gran, {}).keys()))
            for year in years:
                size = 24 if gran == 'hour' else (7 if gran == 'day' else 12)
                arr_m = volume_m.get(gran, {}).get(year, [0]*size)
                arr_s = volume_s.get(gran, {}).get(year, [0]*size)
                volume_merged[gran][year] = [arr_m[i] + arr_s[i] for i in range(size)]

        avg_ans = s.get('avgAns', m.get('avgAns', '0s')) if channel == 'chat' else m.get('avgAns', '0s')
        # CSAT dihitung tertimbang dari total positif/dinilai kedua sumber (bukan ambil salah satu saja),
        # supaya periode yang melewati 31 Juli 2026 (gabungan MongoDB + SQL Server) tetap akurat.
        mongo_feedback = m.get('feedback', [0, 0, 0, 0, 0])
        mongo_dinilai = sum(mongo_feedback)
        mongo_positif = sum(mongo_feedback[3:])
        sql_positif, sql_dinilai = s.get('csat_positif', 0), s.get('csat_dinilai', 0)
        total_dinilai_csat = mongo_dinilai + sql_dinilai
        if total_dinilai_csat > 0:
            csat_pct = round(100.0 * (mongo_positif + sql_positif) / total_dinilai_csat, 2)
        else:
            csat_pct = s.get('csat_percentage', m.get('csat_percentage', 0.0))
        resp_dist = s.get('responseDist', m.get('responseDist', [0, 0, 0]))

        # ✨ BARU: Gabungkan avg_median dengan logika rata-rata tertimbang yang tepat
        avg_median_merged = merge_avg_median(
            m.get('avg_median', {}),
            s.get('avg_median', {}),
            m.get('total', 0),  # Bobot MongoDB
            s.get('total', 0)   # Bobot SQL Server
        )

        merged[channel] = {
            "total": total, "resolved": resolved, "sla_ok_count": sla_ok, "sla_breach_count": sla_breach,
            "sla_met_pct": sla_pct, "warning": warning, "feedback": feedback, "types": types,
            "assigned": assigned, "missed": missed, "avgAns": avg_ans, "volume": volume_merged,
            "avg_median": avg_median_merged, # ✨ Gunakan hasil merge yang baru
            "csat_percentage": csat_pct,
            "responseDist": resp_dist if channel == 'chat' else [0,0,0]
        }
    return merged
# ============================================================
# ✨ BARU: FUNGSI UNTUK TRENDS DARI SQL SERVER (MENGGUNAKAN TABEL 201-205)
# ============================================================

def get_mssql_trends_metrics(start_dt, end_dt):
    """
    Mengambil data tren dari SQL Server menggunakan tabel agregat baru (201-205, 204B).
    ✨ VERSI FINAL: Struktur nested dictionary benar + total/avg/median lengkap + naming key benar.
    ✨ PATCH 2 Des 2026: sub_types sekarang juga membawa breakdown granular (hourly/daily/monthly,
       total+breach+avg+median) dari tabel baru 204B, supaya mode "Detail" di Tren Fleksibel bisa
       menggambar grafik per sub-layanan (sebelumnya hanya total/met/breach datar => frontend fallback
       ke teks ringkasan, bukan chart).
    """
    print(f"\n🔍 [DEBUG BACKEND] get_mssql_trends_metrics dipanggil untuk: {start_dt} s/d {end_dt}")
    query_start_str = start_dt.strftime('%Y-%m-%d')
    query_end_str = end_dt.strftime('%Y-%m-%d')

    def create_default_sub_type():
        return {
            "total": 0, "met": 0, "breach": 0,
            "hourly": [0]*24, "daily": [0]*7, "monthly": [0]*12,
            "hourly_breach": [0]*24, "daily_breach": [0]*7, "monthly_breach": [0]*12,
            "hourly_avg": [0.0]*24, "daily_avg": [0.0]*7, "monthly_avg": [0.0]*12,
            "hourly_breach_avg": [0.0]*24, "daily_breach_avg": [0.0]*7, "monthly_breach_avg": [0.0]*12,
            "hourly_median": [0]*24, "daily_median": [0]*7, "monthly_median": [0]*12,
            "hourly_breach_median": [0]*24, "daily_breach_median": [0]*7, "monthly_breach_median": [0]*12
        }

    def create_default_metrics():
        return {
            "total": 0, "resolved": 0, "sla_met": 0, "sla_breach": 0,
            "on_progress": 0, "sla_pct": 0.0, "sub_types": {},
            "hourly": [0]*24, "daily": [0]*7, "monthly": [0]*12,
            "hourly_breach": [0]*24, "daily_breach": [0]*7, "monthly_breach": [0]*12,
            "hourly_avg": [0.0]*24, "daily_avg": [0.0]*7, "monthly_avg": [0.0]*12,
            "hourly_breach_avg": [0.0]*24, "daily_breach_avg": [0.0]*7, "monthly_breach_avg": [0.0]*12,
            "hourly_median": [0]*24, "daily_median": [0]*7, "monthly_median": [0]*12,
            "hourly_breach_median": [0]*24, "daily_breach_median": [0]*7, "monthly_breach_median": [0]*12
        }

    result = {
        "service": create_default_metrics(),
        "incident": create_default_metrics(),
        "change": create_default_metrics()
    }

    connection = None
    try:
        connection = pymssql.connect(**MSSQL_CONFIG)
        cursor = connection.cursor(as_dict=True)

        # ============================================================
        # 1. AMBIL DATA SUMMARY dari Tabel 201, 202, 203
        # ============================================================
        cursor.execute("""
            SELECT 'service' as jenis, SUM(total_ticket) as total, SUM(total_resolved) as resolved,
                   SUM(total_on_progress) as on_progress, SUM(total_sla_fulfilled) as sla_met, SUM(total_breach_sla) as sla_breach
            FROM [TOSCHAT].[PUSILKI_TOSCHAT_201_SERVICE_SUMMARY] WHERE created_date >= %s AND created_date <= %s
            UNION ALL
            SELECT 'incident' as jenis, SUM(total_ticket), SUM(total_resolved), SUM(total_on_progress),
                   SUM(total_sla_fulfilled), SUM(total_breach_sla)
            FROM [TOSCHAT].[PUSILKI_TOSCHAT_202_INCIDENT_SUMMARY] WHERE created_date >= %s AND created_date <= %s
            UNION ALL
            SELECT 'change' as jenis, SUM(total_ticket), SUM(total_resolved), SUM(total_on_progress),
                   SUM(total_sla_fulfilled), SUM(total_breach_sla)
            FROM [TOSCHAT].[PUSILKI_TOSCHAT_203_CHANGE_SUMMARY] WHERE created_date >= %s AND created_date <= %s
        """, (query_start_str, query_end_str, query_start_str, query_end_str, query_start_str, query_end_str))

        summaries = cursor.fetchall()
        print(f"📊 [DEBUG] Baris data SUMMARY (Tabel 201-203): {len(summaries)}")

        for row in summaries:
            jenis = row['jenis']
            total = int(row['total'] or 0)
            resolved = int(row['resolved'] or 0)
            on_progress = int(row['on_progress'] or 0)
            sla_met = int(row['sla_met'] or 0)
            sla_breach = int(row['sla_breach'] or 0)

            sla_total_measured = sla_met + sla_breach
            sla_pct = round((sla_met / sla_total_measured) * 100, 1) if sla_total_measured > 0 else 0.0

            result[jenis].update({
                "total": total, "resolved": resolved, "on_progress": on_progress,
                "sla_met": sla_met, "sla_breach": sla_breach, "sla_pct": sla_pct
            })

        # ============================================================
        # 2. AMBIL DATA SUB-LAYANAN (TOTAL/MET/BREACH) dari Tabel 204
        # ============================================================
        cursor.execute("""
            SELECT ticket_type, sub_layanan, SUM(total_ticket) as total, SUM(fulfilled_sla) as met, SUM(breach_sla) as breach
            FROM [TOSCHAT].[PUSILKI_TOSCHAT_204_VOLUME_SUBLAYANAN]
            WHERE created_date >= %s AND created_date <= %s GROUP BY ticket_type, sub_layanan
        """, (query_start_str, query_end_str))

        sub_layanan_data = cursor.fetchall()
        print(f"📊 [DEBUG] Baris data SUB-LAYANAN (Tabel 204): {len(sub_layanan_data)}")

        for row in sub_layanan_data:
            jenis = str(row['ticket_type']).lower()
            sub_name = str(row['sub_layanan']).strip() or 'Lainnya'
            if sub_name.lower() in ['none', 'null', '']: sub_name = 'Lainnya'

            if jenis in result:
                if sub_name not in result[jenis]["sub_types"]:
                    result[jenis]["sub_types"][sub_name] = create_default_sub_type()
                result[jenis]["sub_types"][sub_name]["total"] += int(row['total'] or 0)
                result[jenis]["sub_types"][sub_name]["met"] += int(row['met'] or 0)
                result[jenis]["sub_types"][sub_name]["breach"] += int(row['breach'] or 0)
            else:
                print(f"⚠️ [DEBUG] Jenis tiket '{jenis}' tidak dikenali dari tabel 204!")

        # ============================================================
        # 2B. ✨ BARU: AMBIL GRANULARITAS PER SUB-LAYANAN dari Tabel 204B
        #      (Tren Fleksibel Mode "Detail" butuh ini supaya bisa menggambar
        #      grafik, bukan cuma ringkasan angka. Lihat BATII.PUSILKI_TOSCHAT_204B_SUBLAYANAN_FLEKSIBEL_VW)
        # ============================================================
        try:
            cursor.execute("""
                SELECT ticket_type, sub_layanan, created_date, hour_no, weekday_no, month_no, breach_flag, total_ticket
                FROM [TOSCHAT].[PUSILKI_TOSCHAT_204B_SUBLAYANAN_FLEKSIBEL]
                WHERE created_date >= %s AND created_date <= %s
            """, (query_start_str, query_end_str))
            sub_trend_data = cursor.fetchall()
            print(f"📊 [DEBUG] Baris data GRANULAR SUB-LAYANAN (Tabel 204B): {len(sub_trend_data)}")
        except Exception as e204b:
            # Tabel/job 204B mungkin belum ada (misal sebelum SSIS mapping baru dijalankan).
            # Jangan sampai seluruh endpoint error hanya karena fitur tambahan ini belum siap -
            # sub_types tetap punya total/met/breach seperti sebelumnya, hanya tanpa grafik granular.
            print(f"⚠️ [DEBUG] Tabel 204B belum tersedia / query gagal ({e204b}). sub_types tetap diisi tanpa breakdown granular.")
            sub_trend_data = []

        def make_sub_nested():
            return defaultdict(lambda: defaultdict(lambda: defaultdict(int)))

        # granular_sub[jenis][sub_name][is_breach] = {'hourly': {bucket: {date_key: total}}, 'daily': {...}, 'monthly': {...}}
        granular_sub = defaultdict(lambda: defaultdict(lambda: {False: make_sub_nested(), True: make_sub_nested()}))

        for row in sub_trend_data:
            jenis = str(row['ticket_type']).lower()
            if jenis not in result:
                continue
            sub_name = str(row['sub_layanan']).strip() or 'Lainnya'
            if sub_name.lower() in ['none', 'null', '']: sub_name = 'Lainnya'

            date_str = str(row['created_date'])
            month_str = date_str[:7]
            hour = int(row['hour_no'] or 0)
            weekday = _to_date(row['created_date']).weekday()
            month = (int(row['month_no'] or 1) - 1) % 12
            is_breach = int(row['breach_flag'] or 0) == 1
            total = int(row['total_ticket'] or 0)

            bucket = granular_sub[jenis][sub_name][is_breach]
            bucket['hourly'][hour][date_str] += total
            bucket['daily'][weekday][date_str] += total
            bucket['monthly'][month][month_str] += total

            # Pastikan sub_name sudah terdaftar (jaga-jaga kalau tabel 204 lama belum sinkron dengan 204B)
            if sub_name not in result[jenis]["sub_types"]:
                result[jenis]["sub_types"][sub_name] = create_default_sub_type()

        def calc_avg_median_sub(counts_dict, size):
            avg_arr = [0.0] * size
            med_arr = [0] * size
            for i in range(size):
                vals = list(counts_dict[i].values())
                if vals:
                    avg_arr[i] = round(sum(vals) / len(vals), 2)
                    med_arr[i] = round(statistics.median(vals), 2)
            return avg_arr, med_arr

        for jenis, subs in granular_sub.items():
            for sub_name, by_breach in subs.items():
                st = result[jenis]["sub_types"][sub_name]
                for is_breach, suffix in [(False, ''), (True, '_breach')]:
                    data_dict = by_breach[is_breach]

                    for hour in range(24):
                        st[f'hourly{suffix}'][hour] = sum(data_dict['hourly'][hour].values())
                    for day in range(7):
                        st[f'daily{suffix}'][day] = sum(data_dict['daily'][day].values())
                    for month in range(12):
                        st[f'monthly{suffix}'][month] = sum(data_dict['monthly'][month].values())

                    avg_h, med_h = calc_avg_median_sub(data_dict['hourly'], 24)
                    st[f'hourly{suffix}_avg'] = avg_h
                    st[f'hourly{suffix}_median'] = med_h

                    avg_d, med_d = calc_avg_median_sub(data_dict['daily'], 7)
                    st[f'daily{suffix}_avg'] = avg_d
                    st[f'daily{suffix}_median'] = med_d

                    avg_m, med_m = calc_avg_median_sub(data_dict['monthly'], 12)
                    st[f'monthly{suffix}_avg'] = avg_m
                    st[f'monthly{suffix}_median'] = med_m

        # ============================================================
        # 3. AMBIL DATA GRANULAR UNTUK TOTAL/AVG/MEDIAN (Tabel 205)
        # ============================================================
        cursor.execute("""
            SELECT ticket_type, created_date, hour_no, weekday_no, month_no, breach_flag, total_ticket
            FROM [TOSCHAT].[PUSILKI_TOSCHAT_205_TREN_FLEKSIBEL]
            WHERE created_date >= %s AND created_date <= %s
        """, (query_start_str, query_end_str))

        trend_data = cursor.fetchall()
        print(f"📊 [DEBUG] Baris data GRANULAR (Tabel 205): {len(trend_data)}")

        # Struktur nested defaultdict 3 level
        def make_nested():
            return defaultdict(lambda: defaultdict(lambda: defaultdict(int)))

        granular_data = {
            'service': {False: make_nested(), True: make_nested()},
            'incident': {False: make_nested(), True: make_nested()},
            'change': {False: make_nested(), True: make_nested()}
        }

        for row in trend_data:
            jenis = str(row['ticket_type']).lower()
            if jenis not in granular_data:
                continue

            date_str = str(row['created_date'])
            month_str = date_str[:7]

            hour = int(row['hour_no'] or 0)
            weekday = _to_date(row['created_date']).weekday()
            month = (int(row['month_no'] or 1) - 1) % 12

            is_breach = int(row['breach_flag'] or 0) == 1
            total = int(row['total_ticket'] or 0)

            granular_data[jenis][is_breach]['hourly'][hour][date_str] += total
            granular_data[jenis][is_breach]['daily'][weekday][date_str] += total
            granular_data[jenis][is_breach]['monthly'][month][month_str] += total

        # Fungsi helper untuk menghitung avg dan median
        def calc_avg_median(counts_dict, size):
            avg_arr = [0.0] * size
            med_arr = [0] * size
            for i in range(size):
                vals = list(counts_dict[i].values())
                if vals:
                    avg_arr[i] = round(sum(vals) / len(vals), 2)
                    med_arr[i] = round(statistics.median(vals), 2)
            return avg_arr, med_arr

        # ============================================================
        # ✨ PERBAIKAN: Gunakan suffix '_breach' (bukan prefix 'breach_') agar sesuai dengan key default
        # ============================================================
        # 4. ISI SEMUA ARRAY: TOTAL, AVG, DAN MEDIAN
        # ============================================================
        for jenis in ['service', 'incident', 'change']:
            for is_breach, breach_suffix in [(False, ''), (True, '_breach')]:
                data_dict = granular_data[jenis][is_breach]

                # ✨ Hitung TOTAL per bucket
                # Key: 'hourly' atau 'hourly_breach'
                for hour in range(24):
                    result[jenis][f'hourly{breach_suffix}'][hour] = sum(data_dict['hourly'][hour].values())

                for day in range(7):
                    result[jenis][f'daily{breach_suffix}'][day] = sum(data_dict['daily'][day].values())

                for month in range(12):
                    result[jenis][f'monthly{breach_suffix}'][month] = sum(data_dict['monthly'][month].values())

                # ✨ Hitung AVG & MEDIAN per bucket
                # Key: 'hourly_avg' atau 'hourly_breach_avg'
                # Pola: 'hourly' + breach_suffix + '_avg'
                avg_h, med_h = calc_avg_median(data_dict['hourly'], 24)
                result[jenis][f'hourly{breach_suffix}_avg'] = avg_h
                result[jenis][f'hourly{breach_suffix}_median'] = med_h

                avg_d, med_d = calc_avg_median(data_dict['daily'], 7)
                result[jenis][f'daily{breach_suffix}_avg'] = avg_d
                result[jenis][f'daily{breach_suffix}_median'] = med_d

                avg_m, med_m = calc_avg_median(data_dict['monthly'], 12)
                result[jenis][f'monthly{breach_suffix}_avg'] = avg_m
                result[jenis][f'monthly{breach_suffix}_median'] = med_m
        print(f"✅ [DEBUG] get_mssql_trends_metrics selesai.")
        print(f"   ↳ Total Service: {result['service']['total']}, Incident: {result['incident']['total']}, Change: {result['change']['total']}")
        print(f"   ↳ Service daily (total): {result['service']['daily']}")
        print(f"   ↳ Service daily_breach (total): {result['service']['daily_breach']}")
        print(f"   ↳ Service daily_avg: {result['service']['daily_avg']}")
        print(f"   ↳ Jumlah sub_types Service: {len(result['service']['sub_types'])}")

        return result

    except Exception as e:
        print(f"❌ [DEBUG] ERROR fetching trends metrics from SQL Server: {e}")
        import traceback
        traceback.print_exc()
        return {
            "service": create_default_metrics(),
            "incident": create_default_metrics(),
            "change": create_default_metrics()
        }
    finally:
        if connection:
            connection.close()
# ✨ BARU: FUNGSI MERGE TRENDS (MongoDB + SQL Server)
# ============================================================

def merge_trends_metrics(mongo_data, mssql_data):
    """
    Menggabungkan metrik trends dari MongoDB (data mentah) dan SQL Server (data agregat baru).
    ✨ PERBAIKAN: Menggabungkan avg dan median dengan benar.
    ✨ PATCH 2 Des 2026: sub_types sekarang ikut membawa breakdown granular (hourly/daily/monthly).
       MongoDB (data s.d. 31 Juli 2026) belum menghitung breakdown granular per sub-layanan
       (lihat catatan di calculate_trends_metrics), jadi untuk sub_types kita pakai nilai SQL Server
       apa adanya kalau MongoDB tidak punya granular untuk sub tersebut (bukan rata-rata tertimbang
       seperti level atas, supaya tidak mengencerkan data SQL Server dengan nol dari MongoDB).
    """
    merged = {}

    for jenis in ['service', 'incident', 'change']:
        m = mongo_data.get(jenis, {})
        s = mssql_data.get(jenis, {})

        # Penjumlahan nilai absolut
        total = m.get('total', 0) + s.get('total', 0)
        resolved = m.get('resolved', 0) + s.get('resolved', 0)
        sla_met = m.get('sla_met', 0) + s.get('sla_met', 0)
        sla_breach = m.get('sla_breach', 0) + s.get('sla_breach', 0)
        on_progress = m.get('on_progress', 0) + s.get('on_progress', 0)

        sla_total_measured = sla_met + sla_breach
        sla_pct = round((sla_met / sla_total_measured) * 100, 1) if sla_total_measured > 0 else 0.0

        # Gabungkan sub_types (total/met/breach + breakdown granular jika ada)
        sub_types = {}
        for sub_name in set(list(m.get('sub_types', {}).keys()) + list(s.get('sub_types', {}).keys())):
            m_sub = m.get('sub_types', {}).get(sub_name, {})
            s_sub = s.get('sub_types', {}).get(sub_name, {})

            merged_sub = {
                "total": m_sub.get('total', 0) + s_sub.get('total', 0),
                "met": m_sub.get('met', 0) + s_sub.get('met', 0),
                "breach": m_sub.get('breach', 0) + s_sub.get('breach', 0)
            }

            # Breakdown granular: MongoDB saat ini tidak menghitungnya (selalu kosong/nol),
            # jadi pakai apa adanya dari SQL Server jika ada; kalau keduanya tidak punya, isi nol.
            for key, size in [('hourly', 24), ('daily', 7), ('monthly', 12),
                               ('hourly_breach', 24), ('daily_breach', 7), ('monthly_breach', 12),
                               ('hourly_avg', 24), ('daily_avg', 7), ('monthly_avg', 12),
                               ('hourly_breach_avg', 24), ('daily_breach_avg', 7), ('monthly_breach_avg', 12),
                               ('hourly_median', 24), ('daily_median', 7), ('monthly_median', 12),
                               ('hourly_breach_median', 24), ('daily_breach_median', 7), ('monthly_breach_median', 12)]:
                s_val = s_sub.get(key)
                m_val = m_sub.get(key)
                if s_val is not None and any(v != 0 for v in s_val):
                    merged_sub[key] = s_val
                elif m_val is not None:
                    merged_sub[key] = m_val
                else:
                    merged_sub[key] = [0.0]*size if 'avg' in key else [0]*size

            sub_types[sub_name] = merged_sub

        # Gabungkan array volume (penjumlahan elemen per elemen)
        hourly = [m.get('hourly', [0]*24)[i] + s.get('hourly', [0]*24)[i] for i in range(24)]
        daily = [m.get('daily', [0]*7)[i] + s.get('daily', [0]*7)[i] for i in range(7)]
        monthly = [m.get('monthly', [0]*12)[i] + s.get('monthly', [0]*12)[i] for i in range(12)]

        hourly_breach = [m.get('hourly_breach', [0]*24)[i] + s.get('hourly_breach', [0]*24)[i] for i in range(24)]
        daily_breach = [m.get('daily_breach', [0]*7)[i] + s.get('daily_breach', [0]*7)[i] for i in range(7)]
        monthly_breach = [m.get('monthly_breach', [0]*12)[i] + s.get('monthly_breach', [0]*12)[i] for i in range(12)]

        # ✨ BARU: Gabungkan avg dan median (Fallback ke SQL Server jika MongoDB kosong untuk periode tersebut)
        m_total = m.get('total', 0)
        s_total = s.get('total', 0)
        total_weight = m_total + s_total

        def merge_stat(m_stat, s_stat, m_w, s_w, t_w, size, is_median=False):
            if t_w == 0 or s_w == 0:
                return m_stat if m_w > 0 else ([0.0]*size if is_median else [0]*size)
            if m_w == 0:
                return s_stat

            # Rata-rata tertimbang
            m_w_ratio = m_w / t_w
            s_w_ratio = s_w / t_w

            result = []
            for i in range(size):
                val_m = m_stat[i] if i < len(m_stat) else 0
                val_s = s_stat[i] if i < len(s_stat) else 0
                if is_median:
                    # Untuk median, pembulatan ke integer terdekat lebih masuk akal
                    result.append(round(val_m * m_w_ratio + val_s * s_w_ratio))
                else:
                    result.append(round(val_m * m_w_ratio + val_s * s_w_ratio, 2))
            return result

        merged[jenis] = {
            "total": total,
            "resolved": resolved,
            "sla_met": sla_met,
            "sla_breach": sla_breach,
            "on_progress": on_progress,
            "sla_pct": sla_pct,
            "sub_types": sub_types,
            "hourly": hourly,
            "daily": daily,
            "monthly": monthly,
            "hourly_breach": hourly_breach,
            "daily_breach": daily_breach,
            "monthly_breach": monthly_breach,

            # ✨ Gunakan fungsi merge_stat baru
            "hourly_avg": merge_stat(m.get('hourly_avg', [0.0]*24), s.get('hourly_avg', [0.0]*24), m_total, s_total, total_weight, 24, False),
            "daily_avg": merge_stat(m.get('daily_avg', [0.0]*7), s.get('daily_avg', [0.0]*7), m_total, s_total, total_weight, 7, False),
            "monthly_avg": merge_stat(m.get('monthly_avg', [0.0]*12), s.get('monthly_avg', [0.0]*12), m_total, s_total, total_weight, 12, False),

            "hourly_breach_avg": merge_stat(m.get('hourly_breach_avg', [0.0]*24), s.get('hourly_breach_avg', [0.0]*24), m_total, s_total, total_weight, 24, False),
            "daily_breach_avg": merge_stat(m.get('daily_breach_avg', [0.0]*7), s.get('daily_breach_avg', [0.0]*7), m_total, s_total, total_weight, 7, False),
            "monthly_breach_avg": merge_stat(m.get('monthly_breach_avg', [0.0]*12), s.get('monthly_breach_avg', [0.0]*12), m_total, s_total, total_weight, 12, False),

            "hourly_median": merge_stat(m.get('hourly_median', [0]*24), s.get('hourly_median', [0]*24), m_total, s_total, total_weight, 24, True),
            "daily_median": merge_stat(m.get('daily_median', [0]*7), s.get('daily_median', [0]*7), m_total, s_total, total_weight, 7, True),
            "monthly_median": merge_stat(m.get('monthly_median', [0]*12), s.get('monthly_median', [0]*12), m_total, s_total, total_weight, 12, True),

            "hourly_breach_median": merge_stat(m.get('hourly_breach_median', [0]*24), s.get('hourly_breach_median', [0]*24), m_total, s_total, total_weight, 24, True),
            "daily_breach_median": merge_stat(m.get('daily_breach_median', [0]*7), s.get('daily_breach_median', [0]*7), m_total, s_total, total_weight, 7, True),
            "monthly_breach_median": merge_stat(m.get('monthly_breach_median', [0]*12), s.get('monthly_breach_median', [0]*12), m_total, s_total, total_weight, 12, True)
        }

    return merged
# ============================================================
# ✨ BARU: FUNGSI UNTUK WORKLOAD DARI SQL SERVER (Tabel 401-405)
# ============================================================
def get_mssql_workload_data(start_dt, end_dt):
    """
    Mengambil data performa dan duty agent dari SQL Server.
    ✨ VERSI DIAGNOSTIK: Logging detail + perbaikan konversi satuan waktu.
    """
    print(f"\n🔍 [DEBUG BACKEND] get_mssql_workload_data dipanggil: {start_dt} s/d {end_dt}")
    query_start_str = start_dt.strftime('%Y-%m-%d')
    query_end_str = end_dt.strftime('%Y-%m-%d')

    agents_dict = {}
    connection = None

    try:
        connection = pymssql.connect(**MSSQL_CONFIG)
        cursor = connection.cursor(as_dict=True)

        # 1. Tabel 401: Data Dasar
        cursor.execute("""
            SELECT agent_name,
                   SUM(total_ticket) as total_ticket,
                   SUM(total_chat) as total_chat,
                   AVG(avg_response) as avg_response,
                   AVG(avg_rating) as avg_rating,
                   AVG(sla_percentage) as sla_percentage,
                   SUM(workload) as total_workload,
                   SUM(chat_response_seconds_sum) as chat_resp_sum,
                   SUM(chat_response_count) as chat_resp_cnt,
                   SUM(rating_sum) as rating_sum,
                   SUM(rating_count) as rating_cnt
            FROM [TOSCHAT].[PUSILKI_TOSCHAT_401_RANKING_AGENT]
            WHERE created_date >= %s AND created_date <= %s
            GROUP BY agent_name
        """, (query_start_str, query_end_str))

        for row in cursor.fetchall():
            name = str(row['agent_name']).strip()
            if not name or name.lower() == 'root': continue

            # Rata-rata tertimbang; kembali ke rata-rata harian jika job refresh belum mengisi kolom baru
            if row['chat_resp_cnt'] is not None:
                avg_chat_resp = float(row['chat_resp_sum'] or 0) / float(row['chat_resp_cnt']) if row['chat_resp_cnt'] else 0.0
            else:
                avg_chat_resp = float(row['avg_response'] or 0)
            if row['rating_cnt'] is not None:
                avg_rating = float(row['rating_sum'] or 0) / float(row['rating_cnt']) if row['rating_cnt'] else 0.0
            else:
                avg_rating = float(row['avg_rating'] or 0)

            agents_dict[name] = {
                "name": name,
                "ticketAssigned": int(row['total_ticket'] or 0),
                "chatAssigned": int(row['total_chat'] or 0),
                "avgChatResp": avg_chat_resp, # Dalam detik
                "avgRating": f"{avg_rating:.2f}",
                "ticketSLA": f"{float(row['sla_percentage'] or 0):.2f}",
                "workload_score": f"{float(row['total_workload'] or 0):.2f}",
                "duties": []
            }
        print(f"   ↳ [401] Ditemukan {len(agents_dict)} agent.")

        # 2. Tabel 402: Data Done (Prioritas Utama)
        cursor.execute("""
            SELECT agent_name, SUM(chat_done) as chat_done, SUM(ticket_done) as ticket_done
            FROM [TOSCHAT].[PUSILKI_TOSCHAT_402_WORKLOAD_AGENT_DETAIL]
            WHERE created_date >= %s AND created_date <= %s GROUP BY agent_name
        """, (query_start_str, query_end_str))

        for row in cursor.fetchall():
            name = str(row['agent_name']).strip()
            if name in agents_dict:
                agents_dict[name]["chatCompleted"] = int(row['chat_done'] or 0)
                agents_dict[name]["ticketResolved"] = int(row['ticket_done'] or 0)
        print(f"   ↳ [402] Data 'done' diterapkan.")

        # 3. Tabel 403: Performa Tiket
        cursor.execute("""
            SELECT agent_name, SUM(total_resolved) as total_resolved,
                   SUM(sla_fulfilled) as sla_fulfilled, SUM(sla_breach) as sla_breach,
                   AVG(avg_sla_response_seconds) as avg_sla_response_seconds,
                   SUM(sla_consumed_seconds_sum) as consumed_sum,
                   SUM(sla_consumed_count) as consumed_cnt
            FROM [TOSCHAT].[PUSILKI_TOSCHAT_403_PERFORMA_TIKET]
            WHERE created_date >= %s AND created_date <= %s GROUP BY agent_name
        """, (query_start_str, query_end_str))

        for row in cursor.fetchall():
            name = str(row['agent_name']).strip()
            if name in agents_dict:
                # Fallback jika tabel 402 kosong
                if "ticketResolved" not in agents_dict[name]:
                    agents_dict[name]["ticketResolved"] = int(row['total_resolved'] or 0)

                agents_dict[name]["ticketOnProgress"] = max(0, agents_dict[name]["ticketAssigned"] - agents_dict[name]["ticketResolved"])

                # SLA % dari total tiket selesai (tertimbang), bukan rata-rata persentase harian di 401
                resolved_total = int(row['total_resolved'] or 0)
                if resolved_total:
                    agents_dict[name]["ticketSLA"] = f"{100.0 * int(row['sla_fulfilled'] or 0) / resolved_total:.2f}"

                # ✨ PERBAIKAN PENTING: Konversi detik ke MENIT untuk frontend
                if row['consumed_cnt'] is not None:
                    avg_sec = float(row['consumed_sum'] or 0) / float(row['consumed_cnt']) if row['consumed_cnt'] else 0.0
                else:
                    avg_sec = float(row['avg_sla_response_seconds'] or 0)
                agents_dict[name]["avgTicketResp"] = round(avg_sec / 60, 2)
        print(f"   ↳ [403] Data performa tiket diterapkan (avgTicketResp dikonversi ke menit).")

        # 4. Tabel 404: Performa Chat
        cursor.execute("""
            SELECT agent_name, SUM(total_assigned) as total_assigned,
                   SUM(total_completed) as total_completed, SUM(total_on_progress) as total_on_progress
            FROM [TOSCHAT].[PUSILKI_TOSCHAT_404_PERFORMA_CHAT]
            WHERE created_date >= %s AND created_date <= %s GROUP BY agent_name
        """, (query_start_str, query_end_str))

        for row in cursor.fetchall():
            name = str(row['agent_name']).strip()
            if name in agents_dict:
                if "chatCompleted" not in agents_dict[name]:
                    agents_dict[name]["chatCompleted"] = int(row['total_completed'] or 0)
                    agents_dict[name]["chatAssigned"] = int(row['total_assigned'] or 0)
                # On Progress hanya tersedia di 404, jadi selalu diambil dari sini
                agents_dict[name]["chatOnProgress"] = int(row['total_on_progress'] or 0)
        print(f"   ↳ [404] Data performa chat diterapkan.")

        # 5. Tabel 405: Duty
        cursor.execute("""
            SELECT agent_name, ticket_type, SUM(total_workload) as duty_load
            FROM [TOSCHAT].[PUSILKI_TOSCHAT_405_DISTRIBUSI_PENUGASAN]
            WHERE created_date >= %s AND created_date <= %s GROUP BY agent_name, ticket_type
        """, (query_start_str, query_end_str))

        for row in cursor.fetchall():
            name = str(row['agent_name']).strip()
            if name in agents_dict:
                t_type_raw = str(row['ticket_type']).strip()
                t_type = t_type_raw.lower()
                load = int(row['duty_load'] or 0)

                duty_name = f"Piket {t_type_raw.title()}"
                color = "var(--duty-ticket)"

                if any(x in t_type for x in ['chat', 'wa', 'whatsapp', 'live']):
                    duty_name, color = "Piket Chat", "var(--duty-chat)"
                elif any(x in t_type for x in ['shift', 'reguler', 'malam', 'pagi', 'sore']):
                    duty_name, color = "Piket Shift", "var(--duty-shift)"

                agents_dict[name]["duties"].append({"name": duty_name, "value": load, "color": color})
        print(f"   ↳ [405] Data duty diterapkan.")

        # 6. Finalisasi & Logging Sample
        result = []
        for idx, (name, data) in enumerate(agents_dict.items()):
            data.setdefault("ticketResolved", 0)
            data.setdefault("ticketOnProgress", 0)
            data.setdefault("chatCompleted", 0)
            data.setdefault("chatOnProgress", 0)
            data.setdefault("avgTicketResp", 0.0)
            data.setdefault("ticketRating", [0,0,0,0,0])
            data.setdefault("chatRating", [0,0,0,0,0])
            data["id"] = idx
            result.append(data)

        if result:
            print(f"   ✅ [SAMPLE DATA] Agent pertama: {result[0]['name']}")
            print(f"      - ticketAssigned: {result[0]['ticketAssigned']}, ticketResolved: {result[0]['ticketResolved']}")
            print(f"      - chatAssigned: {result[0]['chatAssigned']}, chatCompleted: {result[0]['chatCompleted']}")
            print(f"      - avgTicketResp (menit): {result[0]['avgTicketResp']}, avgChatResp (detik): {result[0]['avgChatResp']}")
            print(f"      - duties: {result[0]['duties']}")

        return result

    except Exception as e:
        print(f"❌ [DEBUG] ERROR: {e}")
        import traceback
        traceback.print_exc()
        return []
    finally:
        if connection: connection.close()
# ============================================================
# ✨ BARU: FUNGSI MERGE WORKLOAD (MongoDB + SQL Server)
# ============================================================

def merge_workload_data(mongo_agents, mssql_agents):
    """Menggabungkan data agent dari MongoDB dan SQL Server berdasarkan nama."""
    merged_dict = {}

    # Masukkan data MongoDB dulu
    for agent in mongo_agents:
        name = agent.get('name', '')
        if name:
            merged_dict[name] = agent.copy()
            merged_dict[name]["workload"] = 0.0 # Reset, akan dihitung ulang atau pakai dari SQL

    # Merge/Timpa dengan data SQL Server
    for agent in mssql_agents:
        name = agent.get('name', '')
        if not name:
            continue

        if name in merged_dict:
            # Penjumlahan metrik untuk periode yang tumpang tindih
            m = merged_dict[name]
            m["ticketAssigned"] = m.get("ticketAssigned", 0) + agent.get("ticketAssigned", 0)
            m["ticketResolved"] = m.get("ticketResolved", 0) + agent.get("ticketResolved", 0)
            m["ticketOnProgress"] = m.get("ticketOnProgress", 0) + agent.get("ticketOnProgress", 0)
            m["chatAssigned"] = m.get("chatAssigned", 0) + agent.get("chatAssigned", 0)
            m["chatCompleted"] = m.get("chatCompleted", 0) + agent.get("chatCompleted", 0)
            m["chatOnProgress"] = m.get("chatOnProgress", 0) + agent.get("chatOnProgress", 0)

            # Untuk SLA, Rating, dan Workload, ambil dari SQL Server jika ada (karena lebih baru/akurat)
            # ticketSLA & workload_score dari SQL Server berupa string, jadi dikonversi dulu sebelum dibandingkan
            if float(agent.get("ticketSLA", 0) or 0) > 0:
                m["ticketSLA"] = agent["ticketSLA"]
            if float(agent.get("workload_score", 0) or 0) > 0:
                m["workload"] = str(agent["workload_score"])
            if agent.get("duties"):
                m["duties"] = agent["duties"]
        else:
            # Agent baru yang hanya ada di SQL Server
            agent["workload"] = str(agent.get("workload_score", 0.0))
            merged_dict[name] = agent

    # Konversi kembali ke list dan urutkan berdasarkan total workload (ticket + chat)
    final_list = list(merged_dict.values())
    final_list.sort(key=lambda x: (x.get("ticketAssigned", 0) + x.get("chatAssigned", 0)), reverse=True)

    # Re-assign ID setelah sorting
    for idx, agent in enumerate(final_list):
        agent["id"] = idx

    return final_list


# ============================================================
# FUNGSI HELPER UNTUK DASHBOARD SUMMARY (TIDAK BERUBAH)
# ============================================================

def build_volume_by_granularity(tickets):
    result = {'hour': defaultdict(lambda: defaultdict(int)), 'day': defaultdict(lambda: defaultdict(int)), 'month': defaultdict(lambda: defaultdict(int))}
    for t in tickets:
        try:
            dt = datetime.strptime(t['tgl_permintaan'], '%Y-%m-%d %H:%M:%S')
            year = str(dt.year)
            result['hour'][year][dt.hour] += 1
            result['day'][year][dt.weekday()] += 1
            result['month'][year][dt.month - 1] += 1
        except Exception:
            pass

    output = {}
    for gran in ['hour', 'day', 'month']:
        output[gran] = {}
        for year in result[gran].keys():
            size = 24 if gran == 'hour' else (7 if gran == 'day' else 12)
            arr = [0] * size
            for idx, count in result[gran][year].items():
                if 0 <= idx < size: arr[idx] = count
            output[gran][year] = arr
    return output

def calculate_avg_median_by_granularity(tickets, start_dt, end_dt):
    result = {'hour': {'avg': [0]*24, 'median': [0]*24}, 'day': {'avg': [0]*7, 'median': [0]*7}, 'month': {'avg': [0]*12, 'median': [0]*12}}
    hourly_per_day, daily_counts, monthly_counts = {}, {}, {}

    for t in tickets:
        try:
            dt = datetime.strptime(t['tgl_permintaan'], '%Y-%m-%d %H:%M:%S')
            date_str = dt.strftime('%Y-%m-%d')
            hourly_per_day.setdefault(date_str, {})
            hourly_per_day[date_str][dt.hour] = hourly_per_day[date_str].get(dt.hour, 0) + 1
            daily_counts[date_str] = daily_counts.get(date_str, 0) + 1
            monthly_counts[dt.strftime('%Y-%m')] = monthly_counts.get(dt.strftime('%Y-%m'), 0) + 1
        except:
            pass

    for hour in range(24):
        values = [hours.get(hour, 0) for hours in hourly_per_day.values()]
        if values:
            result['hour']['avg'][hour] = round(sum(values) / len(values), 2)
            result['hour']['median'][hour] = round(statistics.median(values), 2)

    for weekday in range(7):
        values = []
        current_date = start_dt.date()
        while current_date <= end_dt.date():
            if current_date.weekday() == weekday:
                values.append(daily_counts.get(current_date.strftime('%Y-%m-%d'), 0))
            current_date += timedelta(days=1)
        if values:
            result['day']['avg'][weekday] = round(sum(values) / len(values), 2)
            result['day']['median'][weekday] = round(statistics.median(values), 2)

    for month in range(12):
        values = []
        current_date = start_dt.date().replace(day=1)
        end_month = end_dt.date().replace(day=1)
        while current_date <= end_month:
            if current_date.month - 1 == month:
                values.append(monthly_counts.get(current_date.strftime('%Y-%m'), 0))
            current_date = current_date.replace(year=current_date.year + 1, month=1) if current_date.month == 12 else current_date.replace(month=current_date.month + 1)
        if values:
            result['month']['avg'][month] = round(sum(values) / len(values), 2)
            result['month']['median'][month] = round(statistics.median(values), 2)
    return result

def calculate_metrics(tickets, is_chat=False):
    total = len(tickets)
    if total == 0:
        return {"total": 0, "resolved": 0, "sla_ok_count": 0, "sla_breach_count": 0, "sla_met_pct": 0, "warning": 0, "feedback": [0,0,0,0,0], "types": [0,0,0], "assigned": 0, "missed": 0, "avgAns": "0s", "volume": {"hour": {}, "day": {}, "month": {}}, "csat_percentage": 0.0}

    resolved = sum(1 for t in tickets if str(t.get('status', '')).lower() == 'resolved')
    sla_tickets = [t for t in tickets if str(t.get('jenis_tiket', '')).lower() in ['service', 'incident']]
    sla_total_for_calc = len(sla_tickets)
    sla_ok_count = sum(1 for t in sla_tickets if str(t.get('status_sla', '')).strip().lower() == 'ok')
    sla_breach_count = sla_total_for_calc - sla_ok_count
    sla_met_pct = round((sla_ok_count / sla_total_for_calc) * 100, 1) if sla_total_for_calc > 0 else 0.0

    feedback_counts = [0, 0, 0, 0, 0]
    for t in tickets:
        fb = t.get('feedback')
        if isinstance(fb, (int, float)) and 1 <= fb <= 5: feedback_counts[int(fb)-1] += 1
        elif isinstance(fb, str) and fb.isdigit() and 1 <= int(fb) <= 5: feedback_counts[int(fb)-1] += 1

    types = [0, 0, 0]
    if not is_chat:
        for t in tickets:
            jt = str(t.get('jenis_tiket', '')).lower()
            if 'service' in jt: types[0] += 1
            elif 'incident' in jt: types[1] += 1
            elif 'change' in jt: types[2] += 1

    assigned = sum(1 for t in tickets if t.get('agent_servicedesk'))
    missed = total - assigned
    total_hours = sum(float(t.get('based_waktu_pemenuhan_jam', 0) or 0) for t in tickets)
    avg_seconds = int((total_hours / total * 3600) if total > 0 else 0)

    # Hitung CSAT Percentage dari feedback array
    total_fb = sum(feedback_counts)
    positive_fb = sum(feedback_counts[3:]) # Rating 4 dan 5
    csat_pct = round((positive_fb / total_fb * 100), 2) if total_fb > 0 else 0.0

    return {
        "total": total, "resolved": resolved, "sla_ok_count": sla_ok_count, "sla_breach_count": sla_breach_count,
        "sla_met_pct": sla_met_pct, "warning": sla_breach_count, "feedback": feedback_counts, "types": types,
        "assigned": assigned, "missed": missed, "avgAns": f"{avg_seconds}s", "volume": build_volume_by_granularity(tickets),
        "csat_percentage": csat_pct
    }


# ============================================================
# ENDPOINTS API
# ============================================================

@app.route('/api/dashboard-data')
def api_dashboard_data():
    start_str = request.args.get('start')
    end_str = request.args.get('end')

    if not start_str or not end_str:
        start_str = f"{datetime.now().year}-01-01"
        end_str = datetime.now().strftime('%Y-%m-%d')

    try:
        start_dt = datetime.strptime(start_str, '%Y-%m-%d')
        end_dt = datetime.strptime(end_str, '%Y-%m-%d').replace(hour=23, minute=59, second=59)
    except ValueError:
        start_dt = datetime(datetime.now().year, 1, 1)
        end_dt = datetime.now().replace(hour=23, minute=59, second=59)

    cutoff_date = datetime(2026, 7, 31, 23, 59, 59)

    # 1. MongoDB Metrics
    mongo_metrics = {"chat": {}, "email": {}}
    if start_dt <= cutoff_date:
        mongo_end_dt = min(end_dt, cutoff_date)
        query_start_str = start_dt.strftime('%Y-%m-%d %H:%M:%S')
        query_end_str = mongo_end_dt.strftime('%Y-%m-%d %H:%M:%S')

        all_tickets = list(COLLECTION.find({"tgl_permintaan": {"$gte": query_start_str, "$lte": query_end_str}}))
        chat_channels = ['chat', 'live chat', 'whatsapp', 'wa']
        chat_tickets = [t for t in all_tickets if str(t.get('kanal', '')).lower() in chat_channels]
        email_tickets = [t for t in all_tickets if str(t.get('kanal', '')).lower() not in chat_channels]

        mongo_metrics = {
            "chat": {**calculate_metrics(chat_tickets, is_chat=True), "avg_median": calculate_avg_median_by_granularity(chat_tickets, start_dt, mongo_end_dt)},
            "email": {**calculate_metrics(email_tickets, is_chat=False), "avg_median": calculate_avg_median_by_granularity(email_tickets, start_dt, mongo_end_dt)}
        }

    # 2. SQL Server Metrics
    mssql_metrics = {"chat": {}, "email": {}}
    sql_start_dt = max(start_dt, datetime(2026, 8, 1, 0, 0, 0))
    if end_dt >= sql_start_dt:
        mssql_metrics = get_mssql_aggregated_metrics(sql_start_dt, end_dt)

    # 3. Merge
    return jsonify(merge_mongo_and_mssql_metrics(mongo_metrics, mssql_metrics))

# ============================================================
# FUNGSI HELPER UNTUK TRENDS (DENGAN AGREGASI AKURAT)
# ============================================================

def calculate_trends_metrics(tickets, start_dt, end_dt):
    """Hitung metrik untuk halaman trends per jenis tiket dengan agregasi yang akurat.
    ⚠️ CATATAN (2 Des 2026): sub_types di sini (data MongoDB, s.d. 31 Juli 2026) masih berupa
    total/met/breach datar saja, belum ada breakdown granular per sub-layanan seperti yang baru
    ditambahkan di sisi SQL Server (lihat get_mssql_trends_metrics bagian 2B). Artinya mode "Detail"
    di Tren Fleksibel untuk rentang tanggal yang menyentuh data historis MongoDB masih akan jatuh ke
    ringkasan teks, bukan grafik, untuk bagian periode tsb. Ini scope terpisah yang sengaja belum
    dikerjakan di patch ini - lihat catatan di merge_trends_metrics.
    """
    if not tickets:
        return {
            "total": 0, "resolved": 0, "sla_met": 0, "sla_breach": 0,
            "on_progress": 0, "sla_pct": 0.0, "sub_types": {},
            "hourly": [0]*24, "daily": [0]*7, "monthly": [0]*12,
            "hourly_breach": [0]*24, "daily_breach": [0]*7, "monthly_breach": [0]*12,
            "hourly_avg": [0.0]*24, "daily_avg": [0.0]*7, "monthly_avg": [0.0]*12,
            "hourly_breach_avg": [0.0]*24, "daily_breach_avg": [0.0]*7, "monthly_breach_avg": [0.0]*12,
            "hourly_median": [0]*24, "daily_median": [0]*7, "monthly_median": [0]*12,
            "hourly_breach_median": [0]*24, "daily_breach_median": [0]*7, "monthly_breach_median": [0]*12
        }

    total = len(tickets)
    resolved = sum(1 for t in tickets if str(t.get('status', '')).lower() == 'resolved')

    is_change_batch = str(tickets[0].get('jenis_tiket', '')).lower() == 'change'

    if is_change_batch:
        sla_met = total
        sla_breach = 0
    else:
        sla_met = sum(1 for t in tickets if str(t.get('status_sla', '')).strip().lower() == 'ok')
        sla_breach = total - sla_met

    on_progress = total - resolved
    sla_pct = round((sla_met / total) * 100, 1) if total > 0 else 0.0

    sub_types = {}
    for t in tickets:
        jenis = str(t.get('jenis_tiket', '')).lower()

        if jenis in ['incident', 'change']:
            raw_sub = t.get('kategori')
        else:
            raw_sub = t.get('sub_layanan')

        sub = str(raw_sub).strip() if raw_sub else ''

        if not sub or sub.lower() in ['none', 'null', 'unknown', '']:
            fallback = t.get('layanan')
            sub = str(fallback).strip() if fallback else 'Lainnya'
        if not sub or sub.lower() in ['none', 'null', '']:
            sub = 'Lainnya'

        if sub not in sub_types:
            sub_types[sub] = {"total": 0, "met": 0, "breach": 0}
        sub_types[sub]["total"] += 1

        if is_change_batch:
            sub_types[sub]["met"] += 1
        else:
            if str(t.get('status_sla', '')).strip().lower() == 'ok':
                sub_types[sub]["met"] += 1
            else:
                sub_types[sub]["breach"] += 1

    total_days = (end_dt.date() - start_dt.date()).days + 1

    dow_counts = [0] * 7
    current = start_dt.date()
    while current <= end_dt.date():
        dow_counts[current.weekday()] += 1
        current += timedelta(days=1)

    month_counts = [0] * 12
    current = start_dt.date().replace(day=1)
    end_m = end_dt.date().replace(day=1)
    while current <= end_m:
        month_counts[current.month - 1] += 1
        if current.month == 12:
            current = current.replace(year=current.year + 1, month=1)
        else:
            current = current.replace(month=current.month + 1)

    date_hour = defaultdict(lambda: {'total': 0, 'breach': 0})
    date_dow = defaultdict(lambda: {'total': 0, 'breach': 0})
    ym = defaultdict(lambda: {'total': 0, 'breach': 0})

    for t in tickets:
        try:
            dt = datetime.strptime(t['tgl_permintaan'], '%Y-%m-%d %H:%M:%S')
            date_str = dt.strftime('%Y-%m-%d')
            dow = dt.weekday()
            ym_str = dt.strftime('%Y-%m')
            h = dt.hour

            is_breach = False
            if not is_change_batch:
                is_breach = str(t.get('status_sla', '')).strip().lower() != 'ok'

            date_hour[(date_str, h)]['total'] += 1
            if is_breach: date_hour[(date_str, h)]['breach'] += 1

            date_dow[(date_str, dow)]['total'] += 1
            if is_breach: date_dow[(date_str, dow)]['breach'] += 1

            ym[ym_str]['total'] += 1
            if is_breach: ym[ym_str]['breach'] += 1
        except:
            pass

    def get_stats_with_denoms(data_dict, denoms):
        totals = [0] * len(denoms)
        breaches = [0] * len(denoms)
        avg_totals = [0.0] * len(denoms)
        avg_breaches = [0.0] * len(denoms)
        median_totals = [0] * len(denoms)
        median_breaches = [0] * len(denoms)

        bucket_totals = defaultdict(list)
        bucket_breaches = defaultdict(list)

        for key, val in data_dict.items():
            if isinstance(key, tuple):
                bucket = key[1]
            elif isinstance(key, str):
                bucket = int(key.split('-')[1]) - 1
            else:
                bucket = key

            bucket_totals[bucket].append(val['total'])
            bucket_breaches[bucket].append(val['breach'])
            totals[bucket] += val['total']
            breaches[bucket] += val['breach']

        for i in range(len(denoms)):
            denom = denoms[i]
            if denom == 0:
                continue

            t_vals = bucket_totals.get(i, [])
            b_vals = bucket_breaches.get(i, [])

            padding_t = max(0, denom - len(t_vals))
            padding_b = max(0, denom - len(b_vals))

            full_t_vals = t_vals + [0] * padding_t
            full_b_vals = b_vals + [0] * padding_b

            avg_totals[i] = round(sum(full_t_vals) / denom, 2)
            avg_breaches[i] = round(sum(full_b_vals) / denom, 2)
            median_totals[i] = round(statistics.median(full_t_vals), 2)
            median_breaches[i] = round(statistics.median(full_b_vals), 2)

        return totals, breaches, avg_totals, avg_breaches, median_totals, median_breaches

    hourly, hourly_b, hourly_avg, hourly_b_avg, hourly_med, hourly_b_med = get_stats_with_denoms(
        date_hour, [total_days] * 24
    )
    daily, daily_b, daily_avg, daily_b_avg, daily_med, daily_b_med = get_stats_with_denoms(
        date_dow, dow_counts
    )
    monthly, monthly_b, monthly_avg, monthly_b_avg, monthly_med, monthly_b_med = get_stats_with_denoms(
        ym, month_counts
    )

    return {
        "total": total, "resolved": resolved, "sla_met": sla_met, "sla_breach": sla_breach,
        "on_progress": on_progress, "sla_pct": sla_pct, "sub_types": sub_types,
        "hourly": hourly, "daily": daily, "monthly": monthly,
        "hourly_breach": hourly_b, "daily_breach": daily_b, "monthly_breach": monthly_b,
        "hourly_avg": hourly_avg, "daily_avg": daily_avg, "monthly_avg": monthly_avg,
        "hourly_breach_avg": hourly_b_avg, "daily_breach_avg": daily_b_avg, "monthly_breach_avg": monthly_b_avg,
        "hourly_median": hourly_med, "daily_median": daily_med, "monthly_median": monthly_med,
        "hourly_breach_median": hourly_b_med, "daily_breach_median": daily_b_med, "monthly_breach_median": monthly_b_med
    }

@app.route('/api/trends-data')
def api_trends_data():
    """Endpoint untuk halaman Distribusi & Tren"""
    print("\n" + "="*60)
    print("🔍 [DEBUG BACKEND] /api/trends-data dipanggil")

    start_str = request.args.get('start')
    end_str = request.args.get('end')
    print(f"📅 [DEBUG] Parameter tanggal diterima: start='{start_str}', end='{end_str}'")

    if not start_str or not end_str:
        this_year = datetime.now().year
        start_str = f"{this_year}-01-01"
        end_str = datetime.now().strftime('%Y-%m-%d')

    try:
        start_dt = datetime.strptime(start_str, '%Y-%m-%d')
        end_dt = datetime.strptime(end_str, '%Y-%m-%d').replace(hour=23, minute=59, second=59)
    except ValueError:
        this_year = datetime.now().year
        start_dt = datetime(this_year, 1, 1)
        end_dt = datetime.now().replace(hour=23, minute=59, second=59)

    # Batas waktu pemisah: 31 Juli 2026 23:59:59
    cutoff_date = datetime(2026, 7, 31, 23, 59, 59)

    # 1. Hitung metrik dari MongoDB (jika rentang mencakup ≤ Juli 2026)
    mongo_data = {"service": {}, "incident": {}, "change": {}}
    if start_dt <= cutoff_date:
        print("📊 [DEBUG] Rentang tanggal mencakup MongoDB. Mengambil data historis...")
        mongo_end_dt = min(end_dt, cutoff_date)
        query_start_str = start_dt.strftime('%Y-%m-%d %H:%M:%S')
        query_end_str = mongo_end_dt.strftime('%Y-%m-%d %H:%M:%S')

        all_tickets = list(COLLECTION.find({
            "tgl_permintaan": {"$gte": query_start_str, "$lte": query_end_str}
        }))
        print(f"   ↳ MongoDB menemukan {len(all_tickets)} tiket secara total.")

        service_tickets = [t for t in all_tickets if str(t.get('jenis_tiket', '')).lower() == 'service']
        incident_tickets = [t for t in all_tickets if str(t.get('jenis_tiket', '')).lower() == 'incident']
        change_tickets = [t for t in all_tickets if str(t.get('jenis_tiket', '')).lower() == 'change']

        mongo_data = {
            "service": calculate_trends_metrics(service_tickets, start_dt, mongo_end_dt),
            "incident": calculate_trends_metrics(incident_tickets, start_dt, mongo_end_dt),
            "change": calculate_trends_metrics(change_tickets, start_dt, mongo_end_dt)
        }

    # 2. Hitung metrik dari SQL Server (jika rentang mencakup ≥ Agustus 2026)
    mssql_data = {"service": {}, "incident": {}, "change": {}}
    sql_start_dt = max(start_dt, datetime(2026, 8, 1, 0, 0, 0))

    if end_dt >= sql_start_dt:
        print("📊 [DEBUG] Rentang tanggal mencakup SQL Server. Memanggil get_mssql_trends_metrics...")
        print("   ↳ (Perhatikan log di bawah ini untuk melihat jumlah baris di Tabel 201-205)")
        mssql_data = get_mssql_trends_metrics(sql_start_dt, end_dt)

        print(f"   ↳ HASIL SQL Server: Service Total={mssql_data['service']['total']}, Incident Total={mssql_data['incident']['total']}, Change Total={mssql_data['change']['total']}")

    # 3. Gabungkan kedua metrik
    print("🔄 [DEBUG] Menggabungkan (merge) data MongoDB dan SQL Server...")
    merged_data = merge_trends_metrics(mongo_data, mssql_data)

    print(f"✅ [DEBUG] SELESAI. Total Akhir setelah merge -> Service: {merged_data['service']['total']}, Incident: {merged_data['incident']['total']}, Change: {merged_data['change']['total']}")
    print("="*60 + "\n")

    return jsonify(merged_data)
# ============================================================
# ENDPOINT WORKLOAD (DIUPDATE)
# ============================================================

@app.route('/api/workload-data')
def api_workload_data():
    start_str = request.args.get('start')
    end_str = request.args.get('end')

    if not start_str or not end_str:
        this_year = datetime.now().year
        start_str = f"{this_year}-01-01"
        end_str = datetime.now().strftime('%Y-%m-%d')

    try:
        start_dt = datetime.strptime(start_str, '%Y-%m-%d')
        end_dt = datetime.strptime(end_str, '%Y-%m-%d').replace(hour=23, minute=59, second=59)
    except ValueError:
        this_year = datetime.now().year
        start_dt = datetime(this_year, 1, 1)
        end_dt = datetime.now().replace(hour=23, minute=59, second=59)

    cutoff_date = datetime(2026, 7, 31, 23, 59, 59)

    # 1. Data dari MongoDB
    mongo_agents = []
    if start_dt <= cutoff_date:
        mongo_end_dt = min(end_dt, cutoff_date)
        query_start_str = start_dt.strftime('%Y-%m-%d %H:%M:%S')
        query_end_str = mongo_end_dt.strftime('%Y-%m-%d %H:%M:%S')

        all_tickets = list(COLLECTION.find({
            "tgl_permintaan": {"$gte": query_start_str, "$lte": query_end_str}
        }))

        chat_channels = ['chat', 'live chat', 'whatsapp', 'wa']
        agents_data = defaultdict(lambda: {'tickets': [], 'chats': []})

        for t in all_tickets:
            agents_raw = t.get('agent_servicedesk')
            if not agents_raw or str(agents_raw).strip() == '' or str(agents_raw).lower() == 'none':
                continue

            agent_list = [a.strip() for a in str(agents_raw).split(',') if a.strip()]
            kanal = str(t.get('kanal', '')).lower()

            for agent_name in agent_list:
                if agent_name.lower() == 'none': continue
                if kanal in chat_channels:
                    agents_data[agent_name]['chats'].append(t)
                else:
                    agents_data[agent_name]['tickets'].append(t)

        for idx, (agent_name, data) in enumerate(agents_data.items()):
            tickets, chats = data['tickets'], data['chats']
            ticket_assigned = len(tickets)
            ticket_resolved = sum(1 for t in tickets if str(t.get('status', '')).lower() == 'resolved')
            chat_assigned = len(chats)
            chat_completed = sum(1 for c in chats if str(c.get('status', '')).lower() in ['resolved', 'completed', 'closed'])

            sla_tickets = [t for t in tickets if str(t.get('jenis_tiket', '')).lower() in ['service', 'incident']]
            ticket_sla = round((sum(1 for t in sla_tickets if str(t.get('status_sla', '')).strip().lower() == 'ok') / len(sla_tickets)) * 100, 1) if sla_tickets else 100.0

            mongo_agents.append({
                'id': idx, 'name': agent_name, 'ticketSLA': ticket_sla, 'avgRating': "0.00",
                'ticketAssigned': ticket_assigned, 'ticketResolved': ticket_resolved, 'ticketOnProgress': ticket_assigned - ticket_resolved,
                'chatAssigned': chat_assigned, 'chatCompleted': chat_completed, 'chatOnProgress': chat_assigned - chat_completed,
                'avgChatResp': int((sum(float(c.get('based_waktu_pemenuhan_jam', 0) or 0) for c in chats) / len(chats) * 3600) if chats else 0),
                'avgTicketResp': int((sum(float(t.get('based_waktu_pemenuhan_jam', 0) or 0) for t in tickets) / len(tickets) * 60) if tickets else 0),
                'ticketRating': [0,0,0,0,0], 'chatRating': [0,0,0,0,0], 'duties': [], 'workload': "0.0"
            })

    # 2. Data dari SQL Server
    mssql_agents = []
    sql_start_dt = max(start_dt, datetime(2026, 8, 1, 0, 0, 0))
    if end_dt >= sql_start_dt:
        mssql_agents = get_mssql_workload_data(sql_start_dt, end_dt)

    # 3. Merge
    merged_agents = merge_workload_data(mongo_agents, mssql_agents)

    return jsonify({'agents': merged_agents})


def get_mssql_download_rows(type_filter, status_filter, start_dt, end_dt):
    """Daftar tiket On Progress / Breach SLA dari SQL Server, dengan kriteria yang sama seperti tabel 201-203."""
    if status_filter == 'breach_sla' and type_filter == 'change':
        return []

    category_expr = """CASE
                WHEN t.department_id = 279 AND t.team_id IN (387, 391) THEN 'incident'
                WHEN t.department_id = 280 THEN 'change'
                ELSE 'service'
            END"""
    if status_filter == 'on_progress':
        status_cond = "t.status NOT IN ('solved','closed')"
    else:
        status_cond = "t.status IN ('solved','closed') AND ISNULL(s.is_breached, 0) = 1"

    sql = f"""
        WITH SLA_PER_TICKET AS (
            SELECT ticket_id,
                   MAX(CASE WHEN ISNULL(breached, 0) = 1 THEN 1 ELSE 0 END) AS is_breached,
                   MAX(consumed_seconds) AS consumed_seconds
            FROM {MSSQL_RAW_PREFIX}.[TOSCHAT_TICKET_SLA_SEGMENTS_2026]
            GROUP BY ticket_id
        )
        SELECT t.ticket_id, t.created_at, t.status, t.ticket_source,
               {category_expr} AS category,
               d.name AS department_name,
               COALESCE(NULLIF(u.fullname, ''), NULLIF(u.name, ''), u.username) AS agent_name,
               s.is_breached, s.consumed_seconds
        FROM {MSSQL_RAW_PREFIX}.[TOSCHAT_TICKETS_2026] t
        LEFT JOIN {MSSQL_RAW_PREFIX}.[TOSCHAT_DEPARTMENTS] d ON d.id = t.department_id
        LEFT JOIN {MSSQL_RAW_PREFIX}.[TOSCHAT_USERS] u ON u.id = t.assigned_to
        LEFT JOIN SLA_PER_TICKET s ON s.ticket_id = t.ticket_id
        WHERE t.brand_id = 4
          AND t.ticket_source <> 'webchat'
          AND t.created_at >= %s AND t.created_at <= %s
          AND {status_cond}
          AND {category_expr} = %s
        ORDER BY t.created_at DESC
    """

    rows = []
    connection = None
    try:
        connection = pymssql.connect(**MSSQL_CONFIG)
        cursor = connection.cursor(as_dict=True)
        cursor.execute(sql, (start_dt.strftime('%Y-%m-%d %H:%M:%S'), end_dt.strftime('%Y-%m-%d %H:%M:%S'), type_filter))
        for r in cursor.fetchall():
            created_at = r['created_at']
            if hasattr(created_at, 'strftime'):
                created_at = created_at.strftime('%Y-%m-%d %H:%M:%S')
            if r['is_breached'] is None:
                status_sla = ''
            else:
                status_sla = 'Breach' if int(r['is_breached']) == 1 else 'OK'
            jam = round(float(r['consumed_seconds']) / 3600, 2) if r['consumed_seconds'] is not None else ''
            rows.append({
                'No Tiket': r['ticket_id'], 'Tanggal Permintaan': created_at, 'Jenis Tiket': str(r['category']).title(),
                'Layanan': '', 'Sub Layanan / Kategori': r['department_name'] or '', 'Status': r['status'],
                'Status SLA': status_sla, 'Agent Service Desk': r['agent_name'] or '',
                'Kanal': r['ticket_source'] or '', 'Waktu Pemenuhan (Jam)': jam
            })
    except Exception as e:
        print(f"❌ ERROR fetching download rows from SQL Server: {e}")
    finally:
        if connection:
            connection.close()
    return rows


@app.route('/api/download-tickets')
def download_tickets():
    type_filter = request.args.get('type', '').lower()
    status_filter = request.args.get('status', '').lower()
    start_str = request.args.get('start')
    end_str = request.args.get('end')

    if type_filter not in ['service', 'incident', 'change'] or status_filter not in ['on_progress', 'breach_sla'] or not start_str or not end_str:
        return Response("Parameter tidak valid", status=400)

    try:
        start_dt = datetime.strptime(start_str, '%Y-%m-%d')
        end_dt = datetime.strptime(end_str, '%Y-%m-%d').replace(hour=23, minute=59, second=59)
    except ValueError:
        return Response("Format tanggal tidak valid", status=400)

    cutoff_date = datetime(2026, 7, 31, 23, 59, 59)
    rows = []

    # 1. MongoDB (data s.d. 31 Juli 2026)
    if start_dt <= cutoff_date:
        mongo_end_dt = min(end_dt, cutoff_date)
        query = {
            "tgl_permintaan": {"$gte": start_dt.strftime('%Y-%m-%d %H:%M:%S'), "$lte": mongo_end_dt.strftime('%Y-%m-%d %H:%M:%S')},
            "jenis_tiket": {"$regex": f"^{type_filter}$", "$options": "i"}
        }
        tickets = []
        if status_filter == 'on_progress':
            query["status"] = {"$regex": "^(?!resolved$).*$", "$options": "i"}
            tickets = list(COLLECTION.find(query))
        elif status_filter == 'breach_sla' and type_filter != 'change':
            query["status_sla"] = {"$ne": "ok"}
            tickets = list(COLLECTION.find(query))

        for t in tickets:
            sub_layanan = t.get('sub_layanan') or t.get('kategori') or ''
            if str(sub_layanan).lower() in ['none', 'null', '']: sub_layanan = t.get('layanan', '')
            rows.append({
                'No Tiket': t.get('nomor_tiket', ''), 'Tanggal Permintaan': t.get('tgl_permintaan', ''), 'Jenis Tiket': t.get('jenis_tiket', ''),
                'Layanan': t.get('layanan', ''), 'Sub Layanan / Kategori': sub_layanan, 'Status': t.get('status', ''),
                'Status SLA': t.get('status_sla', ''), 'Agent Service Desk': t.get('agent_servicedesk', ''),
                'Kanal': t.get('kanal', ''), 'Waktu Pemenuhan (Jam)': t.get('based_waktu_pemenuhan_jam', '')
            })

    # 2. SQL Server (data mulai 1 Agustus 2026)
    sql_start_dt = max(start_dt, datetime(2026, 8, 1, 0, 0, 0))
    if end_dt >= sql_start_dt:
        rows.extend(get_mssql_download_rows(type_filter, status_filter, sql_start_dt, end_dt))

    fieldnames = ['No', 'No Tiket', 'Tanggal Permintaan', 'Jenis Tiket', 'Layanan', 'Sub Layanan / Kategori', 'Status', 'Status SLA', 'Agent Service Desk', 'Kanal', 'Waktu Pemenuhan (Jam)']
    output = io.StringIO()
    output.write('﻿')
    writer = csv.DictWriter(output, fieldnames=fieldnames)
    writer.writeheader()

    for idx, row in enumerate(rows, 1):
        writer.writerow({'No': idx, **row})

    filename = f"tickets_{type_filter}_{status_filter}_{start_str}_to_{end_str}.csv"
    return Response(output.getvalue(), mimetype='text/csv; charset=utf-8', headers={'Content-Disposition': f'attachment; filename="{filename}"', 'Cache-Control': 'no-cache'})


# ============================================================
# KONFIGURASI LIVE METRICS API
# ============================================================
LIVE_API_URL = os.getenv('LIVE_API_URL', 'http://cpapi2.wawan.dev.omnicode.id/api/v1/wallboard/live-overview')
LIVE_API_KEY = os.getenv('LIVE_API_KEY', '')

@app.route('/api/live-data')
def api_live_data():
    """Endpoint proxy untuk mengambil data live dari API eksternal dengan aman."""
    if not LIVE_API_KEY or LIVE_API_KEY == 'MASUKKAN_API_KEY_ANDA_DISINI':
        return jsonify({"error": "API Key belum dikonfigurasi di file .env"}), 500

    headers = {
        "x-api-key": LIVE_API_KEY,
        "Accept": "application/json"
    }

    try:
        response = requests.get(LIVE_API_URL, headers=headers, timeout=5)
        response.raise_for_status()

        data = response.json()

        if data.get("success"):
            # ✨ Log struktur untuk debugging (bisa dihapus nanti)
            if "channels" in data:
                print(f"✅ Live API: {len(data['channels'])} channels diterima")
                for ch in data['channels']:
                    print(f"   - {ch.get('key')}: agents={ch.get('agents', {}).get('count', 0)}, queue={ch.get('queue', {}).get('count', 0)}")
            return jsonify(data)
        else:
            return jsonify({"error": "API eksternal mengembalikan status tidak sukses"}), 502

    except requests.exceptions.Timeout:
        print("❌ ERROR: Timeout saat menghubungi Live API")
        return jsonify({"error": "Permintaan ke API eksternal timeout"}), 504
    except requests.exceptions.RequestException as e:
        print(f"❌ ERROR fetching live data: {e}")
        return jsonify({"error": "Gagal mengambil data dari API eksternal"}), 502
    except Exception as e:
        print(f"❌ ERROR parsing live data: {e}")
        return jsonify({"error": "Gagal memproses data dari API eksternal"}), 500
# ============================================================
# ROUTES HALAMAN
# ============================================================

@app.route('/')
@app.route('/summary')
def summary():
    return render_template('summary.html', active_page='summary')

@app.route('/trends')
def trends():
    return render_template('trends.html', active_page='trends')

@app.route('/live')
def live():
    return render_template('live.html', active_page='live')

@app.route('/workload')
def workload():
    return render_template('workload.html', active_page='workload')


if __name__ == '__main__':
    app.run(host='0.0.0.0', debug=True, port=80)
