"""Notifikasi Telegram untuk alert device (tamper, offline, online, kuota).

Sumber kejadiannya tabel `device_alerts` -- tabel yang sama yang dibaca app
untuk pop-up. Jadi apa pun yang memunculkan pop-up di app (telemetry lewat
MQTT maupun HTTP, Last Will "offline" dari broker) otomatis juga dikirim ke
Telegram, tanpa menyentuh jalur ingest. Kalau Telegram lambat atau gagal,
penyimpanan telemetry tidak ikut tertahan.

Cara kerja: tugas latar membaca alert baru (id > kursor) tiap POLL_S detik,
lalu mengirimnya ke semua chat di TELEGRAM_CHAT_IDS lewat Bot API. Kursor
mulai dari alert terakhir saat API start, jadi restart tidak mengirim ulang
riwayat lama. Gangguan sementara (jaringan, 5xx, 429) dicoba lagi di putaran
berikutnya; alert yang sudah lebih tua dari STALE_AFTER dilewati supaya tidak
ada banjir pesan basi setelah gangguan panjang.

Konfigurasi (env):
  TELEGRAM_BOT_TOKEN  token dari @BotFather. Kosong = fitur mati.
  TELEGRAM_CHAT_IDS   satu atau beberapa chat id dipisah koma (chat pribadi
                      atau grup; id grup diawali tanda minus).
"""
import asyncio
import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from html import escape

from sqlalchemy import func, select

from . import models
from .database import async_session

POLL_S = 2
STALE_AFTER = timedelta(minutes=10)
# Firmware membuat satu alert tamper per titik data selama alarm berbunyi
# (bisa beberapa dalam hitungan detik). Ke Telegram cukup satu pesan per
# kejadian; pop-up di app tetap menerima semuanya.
TAMPER_COOLDOWN = timedelta(seconds=60)
# Alat yang sinyalnya lemah bisa putus-sambung tiap puluhan detik. Pop-up app
# tetap menampilkan semuanya, tapi ke Telegram "offline" baru dikirim kalau
# tidak disusul "online" dalam jeda ini; pasangan offline->online yang lebih
# singkat dibuang dua-duanya.
OFFLINE_CONFIRM = timedelta(minutes=2)
NOTIFY_TYPES = {"tamper", "offline", "online", "low_quota"}
WIB = timezone(timedelta(hours=7), "WIB")
_HTTP_TIMEOUT_S = 10

_TASK: asyncio.Task | None = None


def _config() -> tuple[str, list[str]]:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chats = [c.strip() for c in os.getenv("TELEGRAM_CHAT_IDS", "").split(",") if c.strip()]
    return token, chats


def is_configured() -> bool:
    token, chats = _config()
    return bool(token and chats)


def _call_api(token: str, method: str, params: dict) -> tuple[str, str]:
    """Panggil Bot API (blocking, dijalankan lewat to_thread).
    Hasil: ("ok"|"retry"|"fail", keterangan)."""
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/{method}",
        data=json.dumps(params).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=_HTTP_TIMEOUT_S) as resp:
            return "ok", ""
    except urllib.error.HTTPError as exc:
        try:
            detail = json.loads(exc.read().decode()).get("description", "")
        except Exception:
            detail = ""
        # 429 (rate limit) dan 5xx bisa pulih sendiri; 400/401/403 (chat id
        # salah, token salah, bot diblokir) tidak akan berubah kalau dicoba lagi.
        kind = "retry" if exc.code == 429 or exc.code >= 500 else "fail"
        return kind, f"HTTP {exc.code} {detail}".strip()
    except Exception as exc:  # timeout, DNS, koneksi ditolak
        return "retry", str(exc)


async def _send(method: str, params_per_chat: dict) -> tuple[bool, list[dict]]:
    """Kirim ke semua chat. Hasil: (perlu_dicoba_lagi, hasil per chat)."""
    token, chats = _config()
    results, retry = [], False
    for chat in chats:
        kind, detail = await asyncio.to_thread(_call_api, token, method, {"chat_id": chat, **params_per_chat})
        results.append({"chatId": chat, "status": kind, "detail": detail})
        if kind == "retry":
            retry = True
        elif kind == "fail":
            print(f"[telegram] {method} ke chat {chat} gagal permanen: {detail}", flush=True)
    return retry, results


def _fmt_time(value: datetime | None) -> str:
    if value is None:
        return "-"
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(WIB).strftime("%d-%m-%Y %H:%M:%S WIB")


def _position_lines(device: models.Device | None, label: str) -> list[str]:
    if device is None or device.last_lat is None or device.last_lng is None:
        return [f"{label}: belum ada data"]
    lat, lng = device.last_lat, device.last_lng
    link = f"https://www.google.com/maps?q={lat:.6f},{lng:.6f}"
    lines = [f'{label}: <a href="{link}">{lat:.6f}, {lng:.6f}</a>']
    if device.last_speed_knots is not None:
        lines.append(f"Kecepatan: {device.last_speed_knots * 1.852:.1f} km/jam")
    if device.data_source:
        lines.append(f"Jalur data: {escape(device.data_source)}")
    return lines


def build_message(alert: models.DeviceAlert, device: models.Device | None) -> str:
    name = f" ({escape(device.name)})" if device is not None and device.name else ""
    head_device = f"Alat: <b>{escape(alert.device_sn)}</b>{name}"
    when = f"Waktu: {_fmt_time(alert.created_at)}"

    if alert.type == "tamper":
        test = alert.message.startswith("[UJI]")
        title = "🧪 <b>[UJI] Simulasi tamper</b>" if test else "🚨 <b>PERINGATAN: alat diusik!</b>"
        lines = [title, head_device, when, *_position_lines(device, "Posisi")]
        if test:
            lines.append("Ini simulasi dari perintah server, bukan guncangan asli.")
        else:
            lines.append("Segera periksa kendaraan.")
    elif alert.type == "offline":
        lines = [
            "⚠️ <b>Koneksi alat terputus</b>",
            head_device,
            when,
            f"Tidak tersambung lebih dari {int(OFFLINE_CONFIRM.total_seconds() // 60)} menit. "
            "Kemungkinan daya dicabut atau sinyal hilang.",
            *_position_lines(device, "Posisi terakhir"),
            f"Data terakhir: {_fmt_time(device.last_transmitted_at if device else None)}",
        ]
    elif alert.type == "online":
        lines = ["✅ <b>Alat tersambung kembali</b>", head_device, when, *_position_lines(device, "Posisi")]
    elif alert.type == "low_quota":
        lines = [
            "📶 <b>Kuota SIM diduga habis</b>",
            head_device,
            when,
            "Sesi data GSM gagal berulang kali; alat mengirim lewat WiFi. Isi ulang kuota SIM.",
        ]
    else:
        lines = [f"ℹ️ <b>{escape(alert.type)}</b>", head_device, when, escape(alert.message)]
    return "\n".join(lines)


async def _notify(alert: models.DeviceAlert, device: models.Device | None) -> bool:
    """Kirim satu alert. True kalau perlu dicoba lagi nanti."""
    retry, _ = await _send(
        "sendMessage",
        {"text": build_message(alert, device), "parse_mode": "HTML", "disable_web_page_preview": True},
    )
    if retry:
        return True
    # Pin peta di bawah pesan tamper asli, supaya lokasi langsung terlihat
    # tanpa membuka tautan. Gagal di sini tidak mengulang pesan utamanya.
    if (alert.type == "tamper" and not alert.message.startswith("[UJI]")
            and device is not None and device.last_lat is not None and device.last_lng is not None):
        await _send("sendLocation", {"latitude": device.last_lat, "longitude": device.last_lng})
    return False


async def _run():
    async with async_session() as db:
        cursor = (await db.execute(select(func.max(models.DeviceAlert.id)))).scalar() or 0
    last_tamper: dict[str, datetime] = {}
    pending_offline: dict[str, tuple[models.DeviceAlert, datetime]] = {}
    never = datetime.min.replace(tzinfo=timezone.utc)
    print(f"[telegram] Notifikasi aktif, mulai setelah alert id {cursor}", flush=True)

    while True:
        try:
            async with async_session() as db:
                alerts = (await db.execute(
                    select(models.DeviceAlert)
                    .where(models.DeviceAlert.id > cursor)
                    .order_by(models.DeviceAlert.id)
                    .limit(50)
                )).scalars().all()
                for alert in alerts:
                    now = datetime.now(timezone.utc)
                    created = alert.created_at
                    if created.tzinfo is None:
                        created = created.replace(tzinfo=timezone.utc)
                    skip = None
                    if alert.type not in NOTIFY_TYPES:
                        skip = "tipe tidak dikirim"
                    elif now - created > STALE_AFTER:
                        skip = "sudah basi"
                    elif alert.type == "tamper" and now - last_tamper.get(alert.device_sn, never) < TAMPER_COOLDOWN:
                        skip = "masih dalam jeda tamper 60 s"
                    elif alert.type == "offline":
                        pending_offline[alert.device_sn] = (alert, created)
                        skip = "ditahan, menunggu konfirmasi offline 2 menit"
                    elif alert.type == "online" and pending_offline.pop(alert.device_sn, None) is not None:
                        skip = "putus-sambung singkat (offline belum dikirim)"
                    if skip is None:
                        device = (await db.execute(
                            select(models.Device).where(models.Device.sn == alert.device_sn)
                        )).scalar_one_or_none()
                        if await _notify(alert, device):
                            print(f"[telegram] Alert {alert.id} gagal sementara; dicoba lagi", flush=True)
                            break
                        if alert.type == "tamper":
                            last_tamper[alert.device_sn] = now
                        print(f"[telegram] Alert {alert.id} ({alert.type} {alert.device_sn}) terkirim", flush=True)
                    else:
                        print(f"[telegram] Alert {alert.id} ({alert.type}) dilewati: {skip}", flush=True)
                    cursor = alert.id

                # Offline yang sudah lewat jeda konfirmasi tanpa disusul online.
                for sn, (alert, created) in list(pending_offline.items()):
                    if datetime.now(timezone.utc) - created < OFFLINE_CONFIRM:
                        continue
                    device = (await db.execute(
                        select(models.Device).where(models.Device.sn == sn)
                    )).scalar_one_or_none()
                    if device is not None and device.online:
                        pending_offline.pop(sn)  # sudah online lagi lewat jalur lain
                        continue
                    if await _notify(alert, device):
                        print(f"[telegram] Alert {alert.id} gagal sementara; dicoba lagi", flush=True)
                        break
                    pending_offline.pop(sn)
                    print(f"[telegram] Alert {alert.id} (offline {sn}) terkirim setelah konfirmasi", flush=True)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"[telegram] Error: {exc}", flush=True)
        await asyncio.sleep(POLL_S)


async def send_test_message() -> list[dict]:
    """Untuk POST /notifications/telegram/test: kirim pesan uji ke semua chat."""
    text = (
        "🔔 <b>Tes notifikasi Skripsi GPS</b>\n"
        f"Waktu: {_fmt_time(datetime.now(timezone.utc))}\n"
        "Kalau pesan ini masuk, notifikasi tamper/offline/online/kuota akan dikirim ke chat ini."
    )
    _, results = await _send("sendMessage", {"text": text, "parse_mode": "HTML"})
    return results


def start_notifier(loop: asyncio.AbstractEventLoop):
    global _TASK
    if _TASK is not None:
        return
    if not is_configured():
        print("[telegram] TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_IDS belum diset -- notifikasi Telegram mati.", flush=True)
        return
    _TASK = loop.create_task(_run())


def stop_notifier():
    global _TASK
    if _TASK is not None:
        _TASK.cancel()
        _TASK = None
