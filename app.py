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

    PATCH 7 Des 2026: Perbaikan sumber data untuk card "Assigned"/"Unassigned" di channel Chat.
    Sebelumnya metrics["chat"]["assigned"] dan metrics["chat"]["missed"] diambil dari
    PUSILKI_TOSCHAT_113_STATUS_CHAT (kolom total_assigned/total_queue), sementara
    PUSILKI_TOSCHAT_110_ASSIGNED dan PUSILKI_TOSCHAT_111_UNASSIGNED (yang datanya sudah
    diverifikasi konsisten: total_chat = assigned + unassigned, selisih selalu 0) malah
    dipakai untuk metrics["email"] - padahal 110/111 memfilter ticket_source = 'webchat',
    jadi itu data CHAT, bukan email. Ini menyebabkan card Unassigned di dashboard Chat
    selalu menampilkan 0 (karena total_queue di tabel 113 tidak terisi benar), padahal
    data unassigned yang sebenarnya ada dan konsisten di tabel 111.

    Perbaikan: 110/111 sekarang dipakai untuk metrics["chat"]. Sumber assigned/missed
    untuk metrics["email"] untuk sementara di-nol-kan dengan TODO, karena belum ada
    tabel 101-108 yang menyediakan breakdown assigned/unassigned khusus email/ticket -
    jangan pakai 110/111 lagi untuk ini (itu yang menyebabkan bug awal).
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

        # ===== 1. QUERY DATA DASAR (SAMA SEPERTI SEBELUMNYA) =====
        cursor.execute("SELECT SUM(total_tickets) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_101_TOTAL_TICKET] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        total_tickets = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_resolved) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_102_TOTAL_RESOLVED] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        total_resolved = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_fulfilled) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_103_SLA_FULFILLED] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        sla_fulfilled = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_warning) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_104_SLA_WARNING] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        sla_warning = int(cursor.fetchone()['total'] or 0)

        # 104 berisi tiket WARNING (belum breach, >=75% waktu SLA terpakai) - bukan tiket yang benar-benar breach.
        # Breach sebenarnya diambil dari 106, definisinya sama dengan Distribusi & Tren (201-203).
        cursor.execute("SELECT SUM(total_tickets) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_106_SLA_STATUS] WHERE created_date >= %s AND created_date <= %s AND sla_status = 'Breach'", (query_start_str, query_end_str))
        sla_breach = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT ticket_type_name, SUM(total_tickets) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_105_TICKET_TYPE] WHERE created_date >= %s AND created_date <= %s GROUP BY ticket_type_name", (query_start_str, query_end_str))
        ticket_types = {row['ticket_type_name']: int(row['total'] or 0) for row in cursor.fetchall()}

        # 110/111 adalah data CHAT (filter ticket_source = 'webchat' di definisi view-nya),
        # jadi disimpan sebagai chat_total_assigned / chat_total_unassigned - BUKAN untuk email.
        cursor.execute("SELECT SUM(total_assigned) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_110_ASSIGNED] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        chat_total_assigned = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_unassigned) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_111_UNASSIGNED] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        chat_total_unassigned = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_chat) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_109_TOTAL_CHAT] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        total_chat = int(cursor.fetchone()['total'] or 0)

        cursor.execute("SELECT SUM(total_response_seconds) AS total_sec, SUM(total_responded) AS total_cnt, AVG(avg_response_seconds) AS avg_resp FROM [TOSCHAT].[PUSILKI_TOSCHAT_112_AVG_RESPONSE] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        row = cursor.fetchone()
        # Rata-rata tertimbang jumlah chat; kembali ke rata-rata harian jika job refresh belum mengisi kolom baru
        if row['total_cnt']:
            avg_response_seconds = float(row['total_sec'] or 0) / float(row['total_cnt'])
        else:
            avg_response_seconds = float(row['avg_resp'] or 0)

        cursor.execute("SELECT hour_no, SUM(total_ticket) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_108_VOLUME_TICKET] WHERE created_date >= %s AND created_date <= %s GROUP BY hour_no", (query_start_str, query_end_str))
        volume_hourly = {int(row['hour_no']): int(row['total'] or 0) for row in cursor.fetchall()}

        cursor.execute("SELECT created_date, SUM(total_ticket) AS total FROM [TOSCHAT].[PUSILKI_TOSCHAT_108_VOLUME_TICKET] WHERE created_date >= %s AND created_date <= %s GROUP BY created_date", (query_start_str, query_end_str))
        volume_daily = defaultdict(int)
        for row in cursor.fetchall():
            volume_daily[_to_date(row['created_date']).weekday()] += int(row['total'] or 0)

        # year_no ikut dikelompokkan agar filter yang melewati >12 bulan tidak menggabung bulan yang sama dari tahun berbeda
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

        # 113_STATUS_CHAT sekarang hanya dipakai untuk chat_resolved (chat_queue/chat_assigned
        # sudah digantikan oleh chat_total_assigned/chat_total_unassigned dari 110/111 di atas,
        # karena data total_queue di tabel ini tidak sinkron dan menyebabkan card Unassigned = 0).
        cursor.execute("SELECT SUM(total_queue) as queue, SUM(total_assigned) as assigned, SUM(total_resolved) as resolved FROM [TOSCHAT].[PUSILKI_TOSCHAT_113_STATUS_CHAT] WHERE created_date >= %s AND created_date <= %s", (query_start_str, query_end_str))
        status_chat = cursor.fetchone()
        chat_resolved = int(status_chat['resolved'] or 0)
        # chat_queue / chat_assigned (dari 113) disimpan untuk referensi/debug saja, tidak dipakai di metrics lagi.
        chat_queue_legacy = int(status_chat['queue'] or 0)
        chat_assigned_legacy = int(status_chat['assigned'] or 0)

        cursor.execute("SELECT response_time_category, SUM(total_chat) as total FROM [TOSCHAT].[PUSILKI_TOSCHAT_114_RESPONSE_TIME] WHERE created_date >= %s AND created_date <= %s GROUP BY response_time_category", (query_start_str, query_end_str))
        resp_dist = [0, 0, 0]
        for row in cursor.fetchall():
            cat = str(row['response_time_category']).strip().lower()
            total = int(row['total'] or 0)
            # '>2 Menit' dicek lebih dulu karena teksnya juga mengandung '2 menit'
            if '<30' in cat: resp_dist[0] += total
            elif '>2' in cat: resp_dist[2] += total
            elif '30s' in cat or '2m' in cat or '2 menit' in cat: resp_dist[1] += total
            else: resp_dist[2] += total

        # 107 berisi tiket webchat (chat), 115 berisi tiket non-webchat (ticket).
        # Persentase dihitung dari total positif / total dinilai, bukan rata-rata persentase harian.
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

        # Dikelompokkan per tahun sesuai tanggal data (bukan tahun awal filter), agar filter yang melewati batas tahun tidak menumpuk ke satu tahun
        chat_volume_month = dict(volume_chat_monthly_by_year) if volume_chat_monthly_by_year else {str(start_dt.year): [0]*12}

        metrics["chat"] = {
            # assigned & missed sekarang dari view 110/111 (konsisten: total = assigned + missed)
            "total": total_chat, "resolved": chat_resolved, "assigned": chat_total_assigned, "missed": chat_total_unassigned,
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

        # View 101 sudah mengecualikan webchat, jadi tidak perlu dikurangi total_chat lagi
        email_total = total_tickets
        email_volume_hour = {str(start_dt.year): [0]*24}
        for hour, count in volume_hourly.items():
            if 0 <= hour < 24: email_volume_hour[str(start_dt.year)][hour] = count

        email_volume_day = {str(start_dt.year): [0]*7}
        for day, count in volume_daily.items():
            if 0 <= day < 7: email_volume_day[str(start_dt.year)][day] = count

        email_volume_month = dict(volume_monthly_by_year) if volume_monthly_by_year else {str(start_dt.year): [0]*12}

        # SLA Met % dan donut Breach memakai breach sebenarnya (106), sama dengan Distribusi & Tren.
        # Warning (104) tetap dihitung terpisah untuk KPI "warning" (tiket mendekati breach, bukan yang sudah breach).
        sla_total = sla_fulfilled + sla_breach
        sla_pct = round((sla_fulfilled / sla_total) * 100, 1) if sla_total > 0 else 0

        # TODO (7 Des 2026): belum ada tabel 101-108 yang menyediakan breakdown
        # assigned/unassigned khusus untuk channel email/ticket (bukan chat). "assigned"
        # dan "missed" di bawah ini SENGAJA di-nol-kan dulu daripada memakai 110/111 lagi
        # (itu sumber bug sebelumnya - 110/111 adalah data chat, bukan email).
        # Kalau ada tabel/kolom yang tepat untuk ini, sambungkan di sini.
        email_assigned = 0
        email_missed = 0

        metrics["email"] = {
            "total": email_total, "resolved": total_resolved, "assigned": email_assigned, "missed": email_missed,
            "sla_ok_count": sla_fulfilled, "sla_breach_count": sla_breach, "sla_met_pct": sla_pct, "warning": sla_warning,
            "feedback": [0, 0, 0, 0, 0], "types": [ticket_types.get('Service', 0), ticket_types.get('Incident', 0), ticket_types.get('Change', 0)],
            "avgAns": "0s", "csat_percentage": ticket_csat_pct,
            "csat_positif": ticket_csat_positif, "csat_dinilai": ticket_csat_dinilai,
            "volume": {"hour": email_volume_hour, "day": email_volume_day, "month": email_volume_month},
            "avg_median": {
                'hour': {'avg': email_hourly_avg, 'median': email_hourly_median},
                'day': {'avg': email_daily_avg, 'median': email_daily_median},
                'month': {'avg': email_monthly_avg, 'median': email_monthly_median}
            }
        }

        return metrics

    except Exception as e:
        print(f"ERROR fetching aggregated metrics from SQL Server: {e}")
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

    mongo_has_data = any(any(v != 0 for v in mongo_am.get(gran, {}).get('avg', [])) for gran in ['hour', 'day', 'month'])
    mssql_has_data = any(any(v != 0 for v in mssql_am.get(gran, {}).get('avg', [])) for gran in ['hour', 'day', 'month'])

    if mongo_has_data and not mssql_has_data:
        return mongo_am
    if mssql_has_data and not mongo_has_data:
        return mssql_am
    if not mongo_has_data and not mssql_has_data:
        return result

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

        avg_median_merged = merge_avg_median(
            m.get('avg_median', {}),
            s.get('avg_median', {}),
            m.get('total', 0),
            s.get('total', 0)
        )

        merged[channel] = {
            "total": total, "resolved": resolved, "sla_ok_count": sla_ok, "sla_breach_count": sla_breach,
            "sla_met_pct": sla_pct, "warning": warning, "feedback": feedback, "types": types,
            "assigned": assigned, "missed": missed, "avgAns": avg_ans, "volume": volume_merged,
            "avg_median": avg_median_merged,
            "csat_percentage": csat_pct,
            "responseDist": resp_dist if channel == 'chat' else [0,0,0]
        }
    return merged
# ============================================================
# FUNGSI UNTUK TRENDS DARI SQL SERVER (MENGGUNAKAN TABEL 201-205)
# ============================================================

def get_mssql_trends_metrics(start_dt, end_dt):
    """
    Mengambil data tren dari SQL Server menggunakan tabel agregat baru (201-205, 204B).
    """
    print(f"\n[DEBUG BACKEND] get_mssql_trends_metrics dipanggil untuk: {start_dt} s/d {end_dt}")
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
        print(f"[DEBUG] Baris data SUMMARY (Tabel 201-203): {len(summaries)}")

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
        print(f"[DEBUG] Baris data SUB-LAYANAN (Tabel 204): {len(sub_layanan_data)}")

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
                print(f"[DEBUG] Jenis tiket '{jenis}' tidak dikenali dari tabel 204!")

        # ============================================================
        # 2B. AMBIL GRANULARITAS PER SUB-LAYANAN dari Tabel 204B
        # ============================================================
        try:
            cursor.execute("""
                SELECT ticket_type, sub_layanan, created_date, hour_no, weekday_no, month_no, breach_flag, total_ticket
                FROM [TOSCHAT].[PUSILKI_TOSCHAT_204B_SUBLAYANAN_FLEKSIBEL]
                WHERE created_date >= %s AND created_date <= %s
            """, (query_start_str, query_end_str))
            sub_trend_data = cursor.fetchall()
            print(f"[DEBUG] Baris data GRANULAR SUB-LAYANAN (Tabel 204B): {len(sub_trend_data)}")
        except Exception as e204b:
            print(f"[DEBUG] Tabel 204B belum tersedia / query gagal ({e204b}). sub_types tetap diisi tanpa breakdown granular.")
            sub_trend_data = []

        def make_sub_nested():
            return defaultdict(lambda: defaultdict(lambda: defaultdict(int)))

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
        print(f"[DEBUG] Baris data GRANULAR (Tabel 205): {len(trend_data)}")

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
        # 4. ISI SEMUA ARRAY: TOTAL, AVG, DAN MEDIAN
        # ============================================================
        for jenis in ['service', 'incident', 'change']:
            for is_breach, breach_suffix in [(False, ''), (True, '_breach')]:
                data_dict = granular_data[jenis][is_breach]

                for hour in range(24):
                    result[jenis][f'hourly{breach_suffix}'][hour] = sum(data_dict['hourly'][hour].values())

                for day in range(7):
                    result[jenis][f'daily{breach_suffix}'][day] = sum(data_dict['daily'][day].values())

                for month in range(12):
                    result[jenis][f'monthly{breach_suffix}'][month] = sum(data_dict['monthly'][month].values())

                avg_h, med_h = calc_avg_median(data_dict['hourly'], 24)
                result[jenis][f'hourly{breach_suffix}_avg'] = avg_h
                result[jenis][f'hourly{breach_suffix}_median'] = med_h

                avg_d, med_d = calc_avg_median(data_dict['daily'], 7)
                result[jenis][f'daily{breach_suffix}_avg'] = avg_d
                result[jenis][f'daily{breach_suffix}_median'] = med_d

                avg_m, med_m = calc_avg_median(data_dict['monthly'], 12)
                result[jenis][f'monthly{breach_suffix}_avg'] = avg_m
                result[jenis][f'monthly{breach_suffix}_median'] = med_m
        print(f"[DEBUG] get_mssql_trends_metrics selesai.")
        print(f"  Total Service: {result['service']['total']}, Incident: {result['incident']['total']}, Change: {result['change']['total']}")
        print(f"  Jumlah sub_types Service: {len(result['service']['sub_types'])}")

        return result

    except Exception as e:
        print(f"[DEBUG] ERROR fetching trends metrics from SQL Server: {e}")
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
# FUNGSI MERGE TRENDS (MongoDB + SQL Server)
# ============================================================

def merge_trends_metrics(mongo_data, mssql_data):
    """
    Menggabungkan metrik trends dari MongoDB (data mentah) dan SQL Server (data agregat baru).
    """
    merged = {}

    for jenis in ['service', 'incident', 'change']:
        m = mongo_data.get(jenis, {})
        s = mssql_data.get(jenis, {})

        total = m.get('total', 0) + s.get('total', 0)
        resolved = m.get('resolved', 0) + s.get('resolved', 0)
        sla_met = m.get('sla_met', 0) + s.get('sla_met', 0)
        sla_breach = m.get('sla_breach', 0) + s.get('sla_breach', 0)
        on_progress = m.get('on_progress', 0) + s.get('on_progress', 0)

        sla_total_measured = sla_met + sla_breach
        sla_pct = round((sla_met / sla_total_measured) * 100, 1) if sla_total_measured > 0 else 0.0

        sub_types = {}
        for sub_name in set(list(m.get('sub_types', {}).keys()) + list(s.get('sub_types', {}).keys())):
            m_sub = m.get('sub_types', {}).get(sub_name, {})
            s_sub = s.get('sub_types', {}).get(sub_name, {})

            merged_sub = {
                "total": m_sub.get('total', 0) + s_sub.get('total', 0),
                "met": m_sub.get('met', 0) + s_sub.get('met', 0),
                "breach": m_sub.get('breach', 0) + s_sub.get('breach', 0)
            }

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

        hourly = [m.get('hourly', [0]*24)[i] + s.get('hourly', [0]*24)[i] for i in range(24)]
        daily = [m.get('daily', [0]*7)[i] + s.get('daily', [0]*7)[i] for i in range(7)]
        monthly = [m.get('monthly', [0]*12)[i] + s.get('monthly', [0]*12)[i] for i in range(12)]

        hourly_breach = [m.get('hourly_breach', [0]*24)[i] + s.get('hourly_breach', [0]*24)[i] for i in range(24)]
        daily_breach = [m.get('daily_breach', [0]*7)[i] + s.get('daily_breach', [0]*7)[i] for i in range(7)]
        monthly_breach = [m.get('monthly_breach', [0]*12)[i] + s.get('monthly_breach', [0]*12)[i] for i in range(12)]

        m_total = m.get('total', 0)
        s_total = s.get('total', 0)
        total_weight = m_total + s_total

        def merge_stat(m_stat, s_stat, m_w, s_w, t_w, size, is_median=False):
            if t_w == 0 or s_w == 0:
                return m_stat if m_w > 0 else ([0.0]*size if is_median else [0]*size)
            if m_w == 0:
                return s_stat

            m_w_ratio = m_w / t_w
            s_w_ratio = s_w / t_w

            result = []
            for i in range(size):
                val_m = m_stat[i] if i < len(m_stat) else 0
                val_s = s_stat[i] if i < len(s_stat) else 0
                if is_median:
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
# FUNGSI UNTUK WORKLOAD DARI SQL SERVER (Tabel 401-405)
# ============================================================
# TEMPORARY DEBUG (8 Des 2026): lihat komentar di blok except get_mssql_workload_data().
LAST_MSSQL_WORKLOAD_ERROR = None

def get_mssql_workload_data(start_dt, end_dt):
    """
    Mengambil data performa dan duty agent dari SQL Server.
    """
    # FIX 8 Des 2026: "global" cukup dideklarasikan SEKALI di sini, di awal fungsi.
    # Sebelumnya "global LAST_MSSQL_WORKLOAD_ERROR" diulang di beberapa blok except
    # (405C, Distribusi Rating, except besar di akhir fungsi) - itu menyebabkan
    # SyntaxError "name 'LAST_MSSQL_WORKLOAD_ERROR' is assigned to before global
    # declaration", karena Python tidak mengizinkan "global X" diulang di titik manapun
    # dalam fungsi yang sama jika X sudah pernah di-assign sebelumnya (meski assignment
    # itu sendiri sah). Deklarasi tunggal di sini sudah cukup untuk seluruh fungsi.
    global LAST_MSSQL_WORKLOAD_ERROR
    print(f"\n[DEBUG BACKEND] get_mssql_workload_data dipanggil: {start_dt} s/d {end_dt}")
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
                "avgChatResp": avg_chat_resp,
                "avgRating": f"{avg_rating:.2f}",
                "ticketSLA": f"{float(row['sla_percentage'] or 0):.2f}",
                # "workload_score" TIDAK diisi di sini lagi (dulu dari total_workload = snapshot
                # tiket open, definisi yang salah) - dihitung ulang dengan rumus tertimbang yang
                # benar di Section 4B (ticket_done + chat_done*0.8 + shift_hours*0.3).
                "duties": []
            }
        print(f"  [401] Ditemukan {len(agents_dict)} agent.")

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
        print(f"  [402] Data 'done' diterapkan.")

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
                if "ticketResolved" not in agents_dict[name]:
                    agents_dict[name]["ticketResolved"] = int(row['total_resolved'] or 0)

                agents_dict[name]["ticketOnProgress"] = max(0, agents_dict[name]["ticketAssigned"] - agents_dict[name]["ticketResolved"])

                resolved_total = int(row['total_resolved'] or 0)
                if resolved_total:
                    agents_dict[name]["ticketSLA"] = f"{100.0 * int(row['sla_fulfilled'] or 0) / resolved_total:.2f}"

                if row['consumed_cnt'] is not None:
                    avg_sec = float(row['consumed_sum'] or 0) / float(row['consumed_cnt']) if row['consumed_cnt'] else 0.0
                else:
                    avg_sec = float(row['avg_sla_response_seconds'] or 0)
                agents_dict[name]["avgTicketResp"] = round(avg_sec / 60, 2)
        print(f"  [403] Data performa tiket diterapkan (avgTicketResp dikonversi ke menit).")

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
                agents_dict[name]["chatOnProgress"] = int(row['total_on_progress'] or 0)
        print(f"  [404] Data performa chat diterapkan.")

        # 4B. Workload Score - rumus tertimbang (dulu dikenal sbg "rumus Jasnita"):
        #     ROUND(ticket_done + chat_done*0.8 + shift_hours*0.3, 1)
        # PATCH 9 Des 2026: Sebelumnya "workload_score" (lihat Section 1 tabel 401) memakai
        # "total_workload" = COUNT tiket yang sedang OPEN saat ini (snapshot live) - itu
        # definisi yang SALAH untuk kartu "Workload" di halaman Workload Agents. Definisi
        # yang benar adalah rumus tertimbang di atas, memakai jumlah tiket/chat yang SUDAH
        # selesai (ticketResolved/chatCompleted, sudah terkumpul dari tabel 402-404 di atas)
        # plus shift_hours dari tabel materialized [TOSCHAT].[PUSILKI_TOSCHAT_405B_SHIFT_AGENT]
        # (SUM jam durasi shift per agent, dari TOSCHAT_SHIFT_DETAILS.time_start/time_end).
        # Tabel 405B ini sempat berhenti dipakai saat migrasi duty ke 405C ("Hari Penugasan"),
        # tapi job SSIS-nya tetap jalan (step terpisah di job PDE_BATII_TOSCHAT_DAILY), jadi
        # datanya tetap ada dan valid untuk dipakai lagi di sini - validasi manual: agent
        # BT006 shift_hours 22-24 jam/hari (konsisten dengan data mentah 405B yang dicek).
        try:
            cursor.execute("""
                SELECT agent_name, SUM(shift_hours) AS total_shift_hours
                FROM [TOSCHAT].[PUSILKI_TOSCHAT_405B_SHIFT_AGENT]
                WHERE created_date >= %s AND created_date <= %s
                GROUP BY agent_name
            """, (query_start_str, query_end_str))
            shift_hours_map = {str(row['agent_name']).strip(): float(row['total_shift_hours'] or 0)
                               for row in cursor.fetchall()}
            print(f"  [405B] Data shift_hours untuk Workload Score diterapkan.")
        except Exception as e_shift:
            print(f"  [405B] Query shift_hours gagal, Workload Score pakai shift_hours=0 untuk run ini: {e_shift}")
            shift_hours_map = {}
            LAST_MSSQL_WORKLOAD_ERROR = f"[Workload Score saja, bagian lain tetap jalan] {e_shift}"

        for name, data in agents_dict.items():
            ticket_count = data.get("ticketResolved", 0) or 0
            chat_count = data.get("chatCompleted", 0) or 0
            shift_hours = shift_hours_map.get(name, 0.0)
            data["workload_score"] = f"{round(ticket_count + chat_count * 0.8 + shift_hours * 0.3, 1):.1f}"
        print(f"  [WORKLOAD SCORE] Rumus tertimbang (ticket + chat*0.8 + shift_hours*0.3) diterapkan.")

        # 5. "Komposisi Beban Kerja" - Hari Penugasan dari jadwal piket.
        # PATCH 8 Des 2026 (revisi ke-3): tabel 405/405B dibuang, diganti tabel materialized
        # baru [TOSCHAT].[PUSILKI_TOSCHAT_405C_HARI_PENUGASAN] (lihat sql/02_table_datamart_...).
        # Tabel ini diisi SSIS dari view sumber BATII.PUSILKI_TOSCHAT_405C_HARI_PENUGASAN_VW
        # (lihat sql/01_view_source_...), yang sudah menghitung "Hari Penugasan" per agent
        # per kategori (Piket Tiket/Piket Chat/Shift 1/Shift 2) dari TOSCHAT_MAP_USER_SHIFTS
        # JOIN TOSCHAT_SHIFTS, termasuk penyesuaian tanggal edge-case Sabtu/Minggu. Semua
        # logika kategorisasi & pergeseran tanggal itu sekarang ada di VIEW SUMBER, bukan di
        # app.py lagi - lihat file SQL-nya untuk detail aturan kode & edge-case.
        #
        # CATATAN: sebelum job SSIS untuk view & tabel ini dibuat dan dijalankan minimal
        # sekali, query di bawah akan gagal dengan "Invalid object name" (tabelnya belum
        # ada). Dibungkus try/except SENDIRI (bukan ikut except besar di akhir fungsi)
        # supaya kalau gagal, cuma "Komposisi Beban Kerja" yang kosong - bagian lain
        # (Ranking Agent, Performa Tiket/Chat, dll dari tabel 401-404) tetap tampil normal.
        #
        # CATATAN warna: var(--duty-shift1) dan var(--duty-shift2) BELUM TENTU ada di CSS
        # frontend (sebelumnya cuma ada --duty-ticket/--duty-chat/--duty-shift untuk 1 kategori
        # shift). Kalau badge warnanya belum sesuai di halaman, tambahkan 2 variabel CSS baru
        # itu, atau ganti ke "var(--duty-shift)" untuk Shift 1 & 2 sekaligus sebagai fallback.
        try:
            cursor.execute("""
                SELECT agent_name, kategori, COUNT(*) AS hari_penugasan
                FROM [TOSCHAT].[PUSILKI_TOSCHAT_405C_HARI_PENUGASAN]
                WHERE created_date >= %s AND created_date <= %s
                GROUP BY agent_name, kategori
            """, (query_start_str, query_end_str))

            duty_colors = {
                "Piket Tiket": "var(--duty-ticket)",
                "Piket Chat": "var(--duty-chat)",
                "Shift 1": "var(--duty-shift1)",
                "Shift 2": "var(--duty-shift2)",
            }
            for row in cursor.fetchall():
                name = str(row['agent_name']).strip()
                if name in agents_dict:
                    kategori = str(row['kategori']).strip()
                    hari = int(row['hari_penugasan'] or 0)
                    # Hanya tambahkan entri yang benar-benar punya nilai, supaya badge "DUTY"
                    # (dihitung dari len(duties) di frontend) mencerminkan jumlah kategori yang
                    # benar-benar ditangani agent, bukan "selalu N" karena baris selalu ada meski
                    # nilainya 0 (bug lama yang ditemukan sebelumnya).
                    if hari > 0:
                        agents_dict[name]["duties"].append({
                            "name": kategori,
                            "value": hari,
                            "color": duty_colors.get(kategori, "var(--duty-shift)"),
                        })
            print(f"  [405C] Data Komposisi Beban Kerja (Hari Penugasan) diterapkan.")
        except Exception as e_duty:
            # Jangan sampai endpoint workload-data gagal total hanya karena bagian "Komposisi
            # Beban Kerja" ini - tabel PUSILKI_TOSCHAT_405C_HARI_PENUGASAN belum tentu sudah
            # dibuat/diisi SSIS-nya (lihat catatan di atas). agents_dict[name]["duties"] tetap
            # [] (default dari section 1), jadi badge "DUTY" di frontend akan menunjukkan 0
            # untuk sementara, bukan error.
            print(f"  [405C] Query gagal, Komposisi Beban Kerja dilewati untuk run ini: {e_duty}")
            LAST_MSSQL_WORKLOAD_ERROR = f"[Komposisi Beban Kerja saja, bagian lain tetap jalan] {e_duty}"

        # 5B. Distribusi Rating (bintang 1-5) untuk Performa Tiket/Chat.
        # PATCH 8 Des 2026: ticketRating/chatRating sebelumnya SELALU [0,0,0,0,0] -
        # tidak pernah diisi dari query manapun (lihat laporan "data terkait feedback
        # tidak muncul").
        # PATCH 9 Des 2026 (revisi ke-2): percobaan pertama query LANGSUNG ke tabel RAW
        # {MSSQL_RAW_PREFIX}.[TOSCHAT_CONVERSATIONS_2026] GAGAL di produksi - "Invalid
        # object name" (sama persis kasus TOSCHAT_MAP_USER_SHIFTS/405C dulu: tabel raw ini
        # tidak terjangkau dari koneksi datamart). Solusinya sama seperti 405C: dibuat view
        # sumber BATII.PUSILKI_TOSCHAT_406_DISTRIBUSI_RATING_VW (lihat
        # sql/01_view_source_...) + tabel materialized baru
        # [TOSCHAT].[PUSILKI_TOSCHAT_406_DISTRIBUSI_RATING] (lihat sql/02_table_datamart_...),
        # diisi SSIS. app.py sekarang query tabel materialized itu, BUKAN raw table lagi.
        # Logika kategorisasi (csat dari percakapan terakhir per ticket, bintang 1-5,
        # ticket_source='webchat' -> Chat) sekarang ada di VIEW SUMBER - lihat file SQL-nya.
        #
        # CATATAN: sebelum job SSIS utk tabel ini dibuat & dijalankan minimal sekali, query
        # di bawah akan gagal "Invalid object name" (tabelnya belum ada). Dibungkus
        # try/except SENDIRI (pola sama seperti 405C) supaya kalau gagal, cuma distribusi
        # rating yang kosong ([0,0,0,0,0]) - bagian lain tetap tampil normal.
        try:
            cursor.execute("""
                SELECT agent_name, jenis, bintang, SUM(jumlah) AS jumlah
                FROM [TOSCHAT].[PUSILKI_TOSCHAT_406_DISTRIBUSI_RATING]
                WHERE created_date >= %s AND created_date <= %s
                GROUP BY agent_name, jenis, bintang
            """, (query_start_str, query_end_str))

            for row in cursor.fetchall():
                name = str(row['agent_name']).strip()
                if name in agents_dict:
                    bintang = int(row['bintang'] or 0)
                    jumlah = int(row['jumlah'] or 0)
                    if 1 <= bintang <= 5:
                        key = "chatRating" if row['jenis'] == 'Chat' else "ticketRating"
                        if key not in agents_dict[name]:
                            agents_dict[name][key] = [0, 0, 0, 0, 0]
                        agents_dict[name][key][bintang - 1] += jumlah
            print(f"  [406] Distribusi bintang Tiket/Chat diterapkan.")
        except Exception as e_rating:
            print(f"  [406] Query gagal, distribusi bintang dilewati untuk run ini: {e_rating}")
            LAST_MSSQL_WORKLOAD_ERROR = f"[Distribusi Rating saja, bagian lain tetap jalan] {e_rating}"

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
            print(f"  [SAMPLE DATA] Agent pertama: {result[0]['name']}")
            print(f"     ticketAssigned: {result[0]['ticketAssigned']}, ticketResolved: {result[0]['ticketResolved']}")
            print(f"     chatAssigned: {result[0]['chatAssigned']}, chatCompleted: {result[0]['chatCompleted']}")
            print(f"     avgTicketResp (menit): {result[0]['avgTicketResp']}, avgChatResp (detik): {result[0]['avgChatResp']}")
            print(f"     duties: {result[0]['duties']}")

        return result

    except Exception as e:
        print(f"[DEBUG] ERROR: {e}")
        import traceback
        traceback.print_exc()
        # TEMPORARY DEBUG (8 Des 2026): simpan detail error ke variabel global supaya bisa
        # dikirim balik ke response JSON oleh /api/workload-data - karena tidak semua orang
        # yang perlu debug endpoint ini punya akses ke console/log server. HAPUS blok ini
        # (dan pemakaiannya di api_workload_data) setelah root cause ditemukan & diperbaiki.
        LAST_MSSQL_WORKLOAD_ERROR = traceback.format_exc()
        return []
    finally:
        if connection: connection.close()
# ============================================================
# FUNGSI MERGE WORKLOAD (MongoDB + SQL Server)
# ============================================================

def merge_workload_data(mongo_agents, mssql_agents):
    """Menggabungkan data agent dari MongoDB dan SQL Server berdasarkan nama."""
    merged_dict = {}

    for agent in mongo_agents:
        name = agent.get('name', '')
        if name:
            merged_dict[name] = agent.copy()
            merged_dict[name]["workload"] = 0.0

    for agent in mssql_agents:
        name = agent.get('name', '')
        if not name:
            continue

        if name in merged_dict:
            m = merged_dict[name]
            m["ticketAssigned"] = m.get("ticketAssigned", 0) + agent.get("ticketAssigned", 0)
            m["ticketResolved"] = m.get("ticketResolved", 0) + agent.get("ticketResolved", 0)
            m["ticketOnProgress"] = m.get("ticketOnProgress", 0) + agent.get("ticketOnProgress", 0)
            m["chatAssigned"] = m.get("chatAssigned", 0) + agent.get("chatAssigned", 0)
            m["chatCompleted"] = m.get("chatCompleted", 0) + agent.get("chatCompleted", 0)
            m["chatOnProgress"] = m.get("chatOnProgress", 0) + agent.get("chatOnProgress", 0)

            if float(agent.get("ticketSLA", 0) or 0) > 0:
                m["ticketSLA"] = agent["ticketSLA"]
            if float(agent.get("workload_score", 0) or 0) > 0:
                m["workload"] = str(agent["workload_score"])
            if agent.get("duties"):
                m["duties"] = agent["duties"]
        else:
            agent["workload"] = str(agent.get("workload_score", 0.0))
            merged_dict[name] = agent

    final_list = list(merged_dict.values())
    final_list.sort(key=lambda x: (x.get("ticketAssigned", 0) + x.get("chatAssigned", 0)), reverse=True)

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

    total_fb = sum(feedback_counts)
    positive_fb = sum(feedback_counts[3:])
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
    """Hitung metrik untuk halaman trends per jenis tiket dengan agregasi yang akurat."""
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
    print("[DEBUG BACKEND] /api/trends-data dipanggil")

    start_str = request.args.get('start')
    end_str = request.args.get('end')
    print(f"[DEBUG] Parameter tanggal diterima: start='{start_str}', end='{end_str}'")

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

    # 1. Hitung metrik dari MongoDB (jika rentang mencakup <= Juli 2026)
    mongo_data = {"service": {}, "incident": {}, "change": {}}
    if start_dt <= cutoff_date:
        print("[DEBUG] Rentang tanggal mencakup MongoDB. Mengambil data historis...")
        mongo_end_dt = min(end_dt, cutoff_date)
        query_start_str = start_dt.strftime('%Y-%m-%d %H:%M:%S')
        query_end_str = mongo_end_dt.strftime('%Y-%m-%d %H:%M:%S')

        all_tickets = list(COLLECTION.find({
            "tgl_permintaan": {"$gte": query_start_str, "$lte": query_end_str}
        }))
        print(f"  MongoDB menemukan {len(all_tickets)} tiket secara total.")

        service_tickets = [t for t in all_tickets if str(t.get('jenis_tiket', '')).lower() == 'service']
        incident_tickets = [t for t in all_tickets if str(t.get('jenis_tiket', '')).lower() == 'incident']
        change_tickets = [t for t in all_tickets if str(t.get('jenis_tiket', '')).lower() == 'change']

        mongo_data = {
            "service": calculate_trends_metrics(service_tickets, start_dt, mongo_end_dt),
            "incident": calculate_trends_metrics(incident_tickets, start_dt, mongo_end_dt),
            "change": calculate_trends_metrics(change_tickets, start_dt, mongo_end_dt)
        }

    # 2. Hitung metrik dari SQL Server (jika rentang mencakup >= Agustus 2026)
    mssql_data = {"service": {}, "incident": {}, "change": {}}
    sql_start_dt = max(start_dt, datetime(2026, 8, 1, 0, 0, 0))

    if end_dt >= sql_start_dt:
        print("[DEBUG] Rentang tanggal mencakup SQL Server. Memanggil get_mssql_trends_metrics...")
        mssql_data = get_mssql_trends_metrics(sql_start_dt, end_dt)

        print(f"  HASIL SQL Server: Service Total={mssql_data['service']['total']}, Incident Total={mssql_data['incident']['total']}, Change Total={mssql_data['change']['total']}")

    # 3. Gabungkan kedua metrik
    print("[DEBUG] Menggabungkan (merge) data MongoDB dan SQL Server...")
    merged_data = merge_trends_metrics(mongo_data, mssql_data)

    print(f"[DEBUG] SELESAI. Total Akhir setelah merge -> Service: {merged_data['service']['total']}, Incident: {merged_data['incident']['total']}, Change: {merged_data['change']['total']}")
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

    response = {'agents': merged_agents}
    # TEMPORARY DEBUG (8 Des 2026): sertakan traceback error SQL Server (kalau ada) di
    # response JSON supaya kelihatan dari Network tab browser tanpa perlu akses console
    # server. HAPUS blok ini setelah root cause penyebab agents=[] ditemukan & diperbaiki.
    if LAST_MSSQL_WORKLOAD_ERROR:
        response['debug_error'] = LAST_MSSQL_WORKLOAD_ERROR
    return jsonify(response)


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
        print(f"ERROR fetching download rows from SQL Server: {e}")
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
            if "channels" in data:
                print(f"Live API: {len(data['channels'])} channels diterima")
                for ch in data['channels']:
                    print(f"   - {ch.get('key')}: agents={ch.get('agents', {}).get('count', 0)}, queue={ch.get('queue', {}).get('count', 0)}")
            return jsonify(data)
        else:
            return jsonify({"error": "API eksternal mengembalikan status tidak sukses"}), 502

    except requests.exceptions.Timeout:
        print("ERROR: Timeout saat menghubungi Live API")
        return jsonify({"error": "Permintaan ke API eksternal timeout"}), 504
    except requests.exceptions.RequestException as e:
        print(f"ERROR fetching live data: {e}")
        return jsonify({"error": "Gagal mengambil data dari API eksternal"}), 502
    except Exception as e:
        print(f"ERROR parsing live data: {e}")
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
