import hmac
import json
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt
import streamlit as st

TR_TZ = timezone(timedelta(hours=3))

SVG_PAW = """
<svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="#10B981" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
  <circle cx="11" cy="4" r="2"/><circle cx="18" cy="8" r="2"/><circle cx="20" cy="16" r="2"/>
  <path d="M9 10a5 5 0 0 1 5 5v3.5a3.5 3.5 0 0 1-6.84 1.045Q6.52 17.48 4.46 16.84A3.5 3.5 0 0 1 5.5 10Z"/>
</svg>
"""

SVG_CHIP = """
<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
  <rect width="16" height="16" x="4" y="4" rx="2"/><rect width="6" height="6" x="9" y="9" rx="1"/>
  <path d="M15 2v2"/><path d="M15 20v2"/><path d="M2 15h2"/><path d="M2 9h2"/>
  <path d="M20 15h2"/><path d="M20 9h2"/><path d="M9 2v2"/><path d="M9 20v2"/>
</svg>
"""

SVG_DROP = """
<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
  <path d="M12 2.69l5.66 5.66a8 8 0 1 1-11.31 0z"/>
</svg>
"""

SVG_CLOCK = """
<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
  <circle cx="12" cy="12" r="10"/><polyline points="12 6 12 12 16 14"/>
</svg>
"""


def simdi_saat() -> str:
    return datetime.now(TR_TZ).strftime("%H:%M:%S")


def load_secrets() -> tuple[str, int, str, str]:
    """Gizli ayarları st.secrets içinden güvenli şekilde okur."""
    try:
        broker = str(st.secrets.get("MQTT_BROKER", "broker.hivemq.com")).strip()
        port = int(st.secrets.get("MQTT_PORT", 1883))
        topic_prefix = str(st.secrets["MQTT_TOPIC_PREFIX"]).strip().strip("/")
        app_password = str(st.secrets["APP_PASSWORD"])
        if not topic_prefix or not app_password:
            raise KeyError("Bos secret degeri")
        return broker, port, topic_prefix, app_password
    except Exception:
        st.error("Uygulama ayarları eksik. Lütfen yöneticinizle iletişime geçin.")
        st.stop()


class MqttFeederManager:
    """Arka planda tek bir kalıcı MQTT bağlantısı tutan thread-safe yönetici."""

    def __init__(self, broker: str, port: int, topic_prefix: str) -> None:
        self._lock = threading.Lock()
        self.broker = broker
        self.port = port
        self.topic_komut = f"{topic_prefix}/komut"
        self.topic_durum = f"{topic_prefix}/durum"
        self.topic_online = f"{topic_prefix}/online"

        self.broker_connected: bool = False
        self.device_online: str = "unknown"  # "online" | "offline" | "unknown"
        self.kapak: str = "kapali"  # "acik" | "kapali"
        self.aci: int = 0
        self.su: str = "kapali"  # "acik" | "kapali"
        self.food_last_updated: str = "-"
        self.water_last_updated: str = "-"

        client_id = f"streamlit-kap-{uuid.uuid4().hex[:8]}"
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            protocol=mqtt.MQTTv311,
        )
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
        self.client.reconnect_delay_set(min_delay=1, max_delay=10)

        try:
            self.client.connect_async(broker, port, keepalive=30)
            self.client.loop_start()
        except Exception:
            pass

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        ok = not reason_code.is_failure
        with self._lock:
            self.broker_connected = ok

        if ok:
            client.subscribe(self.topic_durum)
            client.subscribe(self.topic_online)

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        with self._lock:
            self.broker_connected = False

    def _on_message(self, client, userdata, msg):
        payload = msg.payload.decode("utf-8", errors="ignore").strip()
        with self._lock:
            if msg.topic == self.topic_online:
                val = payload.lower()
                if val in ("online", "offline"):
                    self.device_online = val
                return

            if msg.topic == self.topic_durum:
                now_str = simdi_saat()
                try:
                    data = json.loads(payload)
                    kapak = data.get("kapak")
                    if kapak in ("acik", "kapali"):
                        if kapak != self.kapak or self.food_last_updated == "-":
                            self.food_last_updated = now_str
                        self.kapak = kapak
                        aci = data.get("aci")
                        self.aci = (
                            int(aci)
                            if isinstance(aci, (int, float))
                            else (180 if kapak == "acik" else 0)
                        )

                    su = data.get("su")
                    if su in ("acik", "kapali"):
                        if su != self.su or self.water_last_updated == "-":
                            self.water_last_updated = now_str
                        self.su = su
                except Exception:
                    val = payload.lower()
                    if val in ("acik", "kapali"):
                        self.kapak = val
                        self.aci = 180 if val == "acik" else 0
                        self.food_last_updated = now_str

    def send_command(self, command: str) -> bool:
        with self._lock:
            connected = self.broker_connected
        if not connected:
            return False

        info = self.client.publish(self.topic_komut, command, qos=0, retain=False)
        ok = info.rc == mqtt.MQTT_ERR_SUCCESS
        if ok:
            now_str = simdi_saat()
            with self._lock:
                if command.startswith("su_"):
                    self.water_last_updated = now_str
                elif command in ("ac", "kapat") or command.startswith("besle"):
                    self.food_last_updated = now_str
        return ok

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "broker_connected": self.broker_connected,
                "device_online": self.device_online,
                "kapak": self.kapak,
                "aci": self.aci,
                "su": self.su,
                "food_last_updated": self.food_last_updated,
                "water_last_updated": self.water_last_updated,
            }


@st.cache_resource
def get_mqtt_manager(broker: str, port: int, topic_prefix: str) -> MqttFeederManager:
    manager = MqttFeederManager(broker, port, topic_prefix)
    deadline = time.time() + 2.0
    while not manager.broker_connected and time.time() < deadline:
        time.sleep(0.1)
    time.sleep(0.25)
    return manager


# --- Sayfa Yapılandırması ---
st.set_page_config(
    page_title="Akıllı Mama & Su Kabı",
    page_icon="🐾",
    layout="wide",
)

# --- Modern Çift Panelli CSS (Light & Dark uyumlu) ---
st.markdown(
    """
    <style>
    .block-container {
        max-width: 1020px !important;
        padding-top: 2rem !important;
        padding-bottom: 2.5rem !important;
    }

    /* Şifre kutusu: type="text" kalır, görsel olarak maskelenir (1Password vb. tetiklenmez) */
    input[aria-label="Erişim Kodu"] {
        -webkit-text-security: disc !important;
        text-security: disc !important;
    }

    /* Üst Başlık */
    .header-box {
        display: flex;
        align-items: center;
        gap: 12px;
    }
    .logo-badge {
        width: 46px;
        height: 46px;
        border-radius: 14px;
        background: rgba(16, 185, 129, 0.12);
        border: 1px solid rgba(16, 185, 129, 0.32);
        display: flex;
        align-items: center;
        justify-content: center;
        flex-shrink: 0;
    }
    .app-title {
        font-size: 22px;
        font-weight: 800;
        letter-spacing: -0.2px;
        margin: 0;
        color: var(--text-color);
    }

    /* Tek Parça Durum Kartı (Rozetler + Yenile Aynı Kutu İçinde Tam Ortalanmış) */
    .st-key-status_bar_container {
        background: var(--secondary-background-color) !important;
        border: 1px solid rgba(148, 163, 184, 0.2) !important;
        border-radius: 16px !important;
        padding: 10px 14px !important;
        margin-top: 4px;
        margin-bottom: 6px;
    }
    .st-key-status_bar_container > div,
    .st-key-status_bar_container [data-testid="stVerticalBlock"],
    .st-key-status_bar_container [data-testid="stColumn"] > div {
        gap: 0 !important;
        padding-top: 0 !important;
        padding-bottom: 0 !important;
        justify-content: center !important;
    }
    .st-key-status_bar_container [data-testid="stHorizontalBlock"] {
        align-items: center !important;
    }
    .st-key-status_bar_container [data-testid="stElementContainer"],
    .st-key-status_bar_container [data-testid="stMarkdown"],
    .st-key-status_bar_container [data-testid="stMarkdownContainer"],
    .st-key-status_bar_container [data-testid="stMarkdownContainer"] p {
        margin: 0 !important;
        padding: 0 !important;
        display: flex !important;
        align-items: center !important;
    }
    .pills-wrap {
        display: flex;
        align-items: center;
        flex-wrap: wrap;
        gap: 8px;
        min-height: 36px;
    }
    .status-pill {
        display: inline-flex;
        align-items: center;
        gap: 7px;
        padding: 6px 12px;
        border-radius: 999px;
        font-size: 12.5px;
        font-weight: 700;
        line-height: 1.1;
        white-space: nowrap;
    }
    .pill-green {
        background: rgba(16, 185, 129, 0.13);
        border: 1px solid rgba(16, 185, 129, 0.35);
        color: #10B981;
    }
    .pill-amber {
        background: rgba(245, 158, 11, 0.13);
        border: 1px solid rgba(245, 158, 11, 0.35);
        color: #F59E0B;
    }
    .pill-red {
        background: rgba(239, 68, 68, 0.13);
        border: 1px solid rgba(239, 68, 68, 0.35);
        color: #EF4444;
    }
    .pill-dot {
        width: 7px;
        height: 7px;
        border-radius: 999px;
        display: inline-block;
    }

    /* Kompakt Çıkış ve Yenile Butonları */
    .st-key-btn_logout button,
    .st-key-btn_refresh button {
        border-radius: 12px !important;
        padding: 0.42rem 0.75rem !important;
        min-height: 36px !important;
        font-size: 13px !important;
        font-weight: 600 !important;
        border: 1px solid rgba(148, 163, 184, 0.28) !important;
        background: rgba(148, 163, 184, 0.08) !important;
        color: var(--text-color) !important;
        transition: all 0.15s ease !important;
    }
    .st-key-btn_logout button:hover,
    .st-key-btn_refresh button:hover {
        border-color: rgba(148, 163, 184, 0.55) !important;
        background: rgba(148, 163, 184, 0.16) !important;
    }

    /* Durum Kartları (Mama & Su) */
    .st-key-status_card_open,
    .st-key-status_card_closed,
    .st-key-water_card_open,
    .st-key-water_card_closed {
        background: var(--secondary-background-color) !important;
        border-radius: 24px !important;
        padding: 22px 18px 18px 18px !important;
        margin: 6px 0 14px 0 !important;
        text-align: center;
    }
    .st-key-status_card_open {
        border: 1.5px solid rgba(16, 185, 129, 0.52) !important;
    }
    .st-key-status_card_closed {
        border: 1.5px solid rgba(245, 158, 11, 0.45) !important;
    }
    .st-key-water_card_open {
        border: 1.5px solid rgba(14, 165, 233, 0.62) !important;
    }
    .st-key-water_card_closed {
        border: 1.5px solid rgba(100, 116, 139, 0.42) !important;
    }

    /* Ortadaki Yuvarlak Tıklanabilir Toggle Butonları (Mama Kilidi + Su Damlası) */
    .st-key-btn_lock_open,
    .st-key-btn_lock_closed,
    .st-key-btn_water_toggle_open,
    .st-key-btn_water_toggle_closed {
        width: 100% !important;
        display: flex !important;
        justify-content: center !important;
        align-items: center !important;
    }
    .st-key-btn_lock_open > div,
    .st-key-btn_lock_closed > div,
    .st-key-btn_water_toggle_open > div,
    .st-key-btn_water_toggle_closed > div,
    .st-key-btn_lock_open [data-testid="stButton"],
    .st-key-btn_lock_closed [data-testid="stButton"],
    .st-key-btn_water_toggle_open [data-testid="stButton"],
    .st-key-btn_water_toggle_closed [data-testid="stButton"] {
        width: 100% !important;
        display: flex !important;
        justify-content: center !important;
        align-items: center !important;
    }
    .st-key-btn_lock_open button,
    .st-key-btn_lock_closed button,
    .st-key-btn_water_toggle_open button,
    .st-key-btn_water_toggle_closed button {
        width: 112px !important;
        min-width: 112px !important;
        max-width: 112px !important;
        height: 112px !important;
        min-height: 112px !important;
        border-radius: 50% !important;
        padding: 0 !important;
        margin: 4px auto 6px auto !important;
        display: flex !important;
        align-items: center !important;
        justify-content: center !important;
        transition: transform 0.15s ease, box-shadow 0.2s ease !important;
    }
    .st-key-btn_lock_open button {
        background: rgba(16, 185, 129, 0.14) !important;
        border: 3px solid #10B981 !important;
        color: #10B981 !important;
    }
    .st-key-btn_lock_open button:hover {
        transform: scale(1.04);
        box-shadow: 0 0 22px rgba(16, 185, 129, 0.35);
    }
    .st-key-btn_lock_closed button {
        background: rgba(245, 158, 11, 0.14) !important;
        border: 3px solid #F59E0B !important;
        color: #F59E0B !important;
    }
    .st-key-btn_lock_closed button:hover {
        transform: scale(1.04);
        box-shadow: 0 0 22px rgba(245, 158, 11, 0.32);
    }
    .st-key-btn_water_toggle_open button {
        background: rgba(14, 165, 233, 0.18) !important;
        border: 3px solid #0EA5E9 !important;
        color: #38BDF8 !important;
    }
    .st-key-btn_water_toggle_open button:hover {
        transform: scale(1.04);
        box-shadow: 0 0 22px rgba(14, 165, 233, 0.42);
    }
    .st-key-btn_water_toggle_closed button {
        background: rgba(100, 116, 139, 0.14) !important;
        border: 3px solid #64748B !important;
        color: #94A3B8 !important;
    }
    .st-key-btn_water_toggle_closed button:hover {
        transform: scale(1.04);
        box-shadow: 0 0 20px rgba(56, 189, 248, 0.28);
        border-color: #38BDF8 !important;
        color: #38BDF8 !important;
    }
    .st-key-btn_lock_open button span[data-testid="stIconMaterial"],
    .st-key-btn_lock_closed button span[data-testid="stIconMaterial"],
    .st-key-btn_water_toggle_open button span[data-testid="stIconMaterial"],
    .st-key-btn_water_toggle_closed button span[data-testid="stIconMaterial"] {
        font-size: 48px !important;
        line-height: 1 !important;
        margin: 0 !important;
    }

    .metrics-bar {
        display: flex;
        justify-content: space-around;
        align-items: center;
        background: var(--background-color);
        border: 1px solid rgba(148, 163, 184, 0.16);
        border-radius: 12px;
        padding: 10px 12px;
        margin-top: 14px;
        font-size: 12.5px;
        color: var(--text-color);
        gap: 6px;
    }
    .metric-item {
        display: inline-flex;
        align-items: center;
        gap: 6px;
        opacity: 0.9;
    }
    .metric-divider {
        width: 1px;
        height: 16px;
        background: rgba(148, 163, 184, 0.25);
    }
    .muted-label {
        font-size: 11.5px;
        font-weight: 700;
        letter-spacing: 1.2px;
        color: var(--text-color);
        opacity: 0.55;
        text-transform: uppercase;
    }
    .muted-desc {
        font-size: 13px;
        color: var(--text-color);
        opacity: 0.72;
        margin-top: 4px;
    }

    /* Mama Kontrol Butonları */
    .st-key-btn_open_active button,
    .st-key-btn_open_idle button,
    .st-key-btn_close_active button,
    .st-key-btn_close_idle button,
    .st-key-btn_water_open_active button,
    .st-key-btn_water_open_idle button,
    .st-key-btn_water_close_active button,
    .st-key-btn_water_close_idle button {
        min-height: 68px !important;
        border-radius: 18px !important;
        font-size: 14.5px !important;
        font-weight: 800 !important;
        letter-spacing: 0.3px !important;
        color: #FFFFFF !important;
        transition: transform 0.12s ease, filter 0.15s ease !important;
    }
    .st-key-btn_open_active button {
        background: #059669 !important;
        border: 2px solid #34D399 !important;
    }
    .st-key-btn_open_idle button {
        background: #064E3B !important;
        border: 2px solid rgba(16, 185, 129, 0.35) !important;
    }
    .st-key-btn_close_active button {
        background: #D97706 !important;
        border: 2px solid #FBBF24 !important;
    }
    .st-key-btn_close_idle button {
        background: #451A03 !important;
        border: 2px solid rgba(245, 158, 11, 0.35) !important;
    }

    /* Su Kontrol Butonları */
    .st-key-btn_water_open_active button {
        background: #0284C7 !important;
        border: 2px solid #38BDF8 !important;
    }
    .st-key-btn_water_open_idle button {
        background: #0C4A6E !important;
        border: 2px solid rgba(56, 189, 248, 0.35) !important;
    }
    .st-key-btn_water_close_active button {
        background: #334155 !important;
        border: 2px solid #94A3B8 !important;
    }
    .st-key-btn_water_close_idle button {
        background: #991B1B !important;
        border: 2px solid #F87171 !important;
    }

    .st-key-btn_open_active button:hover,
    .st-key-btn_open_idle button:hover,
    .st-key-btn_close_active button:hover,
    .st-key-btn_close_idle button:hover,
    .st-key-btn_water_open_active button:hover,
    .st-key-btn_water_open_idle button:hover,
    .st-key-btn_water_close_active button:hover,
    .st-key-btn_water_close_idle button:hover {
        filter: brightness(1.1);
    }

    /* Süreli Mama & Su Ver Butonları + Yanındaki Aşağı Ok Butonları */
    .st-key-btn_feed button,
    .st-key-btn_water_dose button {
        min-height: 54px !important;
        border-radius: 16px !important;
        font-size: 14px !important;
        font-weight: 700 !important;
        background: #1E293B !important;
        border: 1.5px solid #334155 !important;
        color: #F8FAFC !important;
        transition: all 0.15s ease !important;
    }
    .st-key-btn_feed button:hover {
        background: #273549 !important;
        border-color: #10B981 !important;
    }
    .st-key-btn_water_dose button:hover {
        background: #273549 !important;
        border-color: #38BDF8 !important;
    }
    .st-key-btn_portion_toggle button,
    .st-key-btn_water_toggle_arrow button {
        min-height: 54px !important;
        border-radius: 16px !important;
        background: #1E293B !important;
        border: 1.5px solid #334155 !important;
        color: #F8FAFC !important;
        padding: 0 !important;
        transition: all 0.15s ease !important;
    }
    .st-key-btn_portion_toggle button:hover {
        background: #273549 !important;
        border-color: #10B981 !important;
        color: #10B981 !important;
    }
    .st-key-btn_water_toggle_arrow button:hover {
        background: #273549 !important;
        border-color: #38BDF8 !important;
        color: #38BDF8 !important;
    }
    .st-key-btn_portion_toggle button span[data-testid="stIconMaterial"],
    .st-key-btn_water_toggle_arrow button span[data-testid="stIconMaterial"] {
        font-size: 24px !important;
        margin: 0 !important;
    }

    /* Açılır Checkbox Panelleri */
    .st-key-portion_panel,
    .st-key-water_panel {
        background: var(--secondary-background-color) !important;
        border: 1px solid rgba(148, 163, 184, 0.22) !important;
        border-radius: 16px !important;
        padding: 14px 16px !important;
        margin-top: 6px !important;
    }

    /* Giriş & Yüklenme Kartları (Dar ve Ortalanmış) */
    .login-wrap {
        max-width: 420px;
        margin: 36px auto 14px auto;
    }
    .login-box {
        background: var(--secondary-background-color);
        border: 1px solid rgba(148, 163, 184, 0.2);
        border-radius: 22px;
        padding: 26px 22px 18px 22px;
        text-align: center;
    }
    .st-key-btn_login button {
        min-height: 46px !important;
        border-radius: 14px !important;
        font-size: 15px !important;
        font-weight: 700 !important;
        background: #059669 !important;
        border: 1px solid #34D399 !important;
        color: #FFFFFF !important;
    }
    .loading-card {
        max-width: 440px;
        background: var(--secondary-background-color);
        border: 1px solid rgba(16, 185, 129, 0.3);
        border-radius: 22px;
        padding: 44px 24px;
        text-align: center;
        margin: 48px auto 0 auto;
    }
    .spinner-ring {
        width: 42px;
        height: 42px;
        border: 3.5px solid rgba(16, 185, 129, 0.2);
        border-top-color: #10B981;
        border-radius: 50%;
        margin: 18px auto 14px auto;
        animation: kapspin 0.8s linear infinite;
    }
    @keyframes kapspin {
        to { transform: rotate(360deg); }
    }
    </style>
    """,
    unsafe_allow_html=True,
)

MQTT_BROKER, MQTT_PORT, TOPIC_PREFIX, APP_PASSWORD = load_secrets()

# --- Oturum, Mama ve Su Durumları ---
if "authenticated" not in st.session_state:
    st.session_state.authenticated = False
if "is_loading_panel" not in st.session_state:
    st.session_state.is_loading_panel = False
if "login_error" not in st.session_state:
    st.session_state.login_error = False

# Mama Porsiyon State'leri (1, 3, 5, Diğer: 1-10 sn)
if "portion_dropdown_open" not in st.session_state:
    st.session_state.portion_dropdown_open = False
if "portion_preset" not in st.session_state:
    st.session_state.portion_preset = "1"
if "portion_custom" not in st.session_state:
    st.session_state.portion_custom = 2
if "cb_portion_1" not in st.session_state:
    st.session_state.cb_portion_1 = True
    st.session_state.cb_portion_3 = False
    st.session_state.cb_portion_5 = False
    st.session_state.cb_portion_other = False

# Su Süre State'leri (2, 5, 10, Diğer: 1-30 sn)
if "water_dropdown_open" not in st.session_state:
    st.session_state.water_dropdown_open = False
if "water_preset" not in st.session_state:
    st.session_state.water_preset = "2"
if "water_custom" not in st.session_state:
    st.session_state.water_custom = 4
if "cb_water_2" not in st.session_state:
    st.session_state.cb_water_2 = True
    st.session_state.cb_water_5 = False
    st.session_state.cb_water_10 = False
    st.session_state.cb_water_other = False


def select_portion(choice: str) -> None:
    st.session_state.portion_preset = choice
    st.session_state.cb_portion_1 = choice == "1"
    st.session_state.cb_portion_3 = choice == "3"
    st.session_state.cb_portion_5 = choice == "5"
    st.session_state.cb_portion_other = choice == "other"


def get_active_portion() -> int:
    preset = st.session_state.portion_preset
    if preset == "1":
        return 1
    if preset == "3":
        return 3
    if preset == "5":
        return 5
    return int(st.session_state.portion_custom)


def select_water(choice: str) -> None:
    st.session_state.water_preset = choice
    st.session_state.cb_water_2 = choice == "2"
    st.session_state.cb_water_5 = choice == "5"
    st.session_state.cb_water_10 = choice == "10"
    st.session_state.cb_water_other = choice == "other"


def get_active_water_seconds() -> int:
    preset = st.session_state.water_preset
    if preset == "2":
        return 2
    if preset == "5":
        return 5
    if preset == "10":
        return 10
    return int(st.session_state.water_custom)


def try_login() -> None:
    entered = st.session_state.get("access_code_input", "")
    if not entered:
        return
    if hmac.compare_digest(entered, APP_PASSWORD):
        st.session_state.authenticated = True
        st.session_state.is_loading_panel = True
        st.session_state.login_error = False
        st.session_state.access_code_input = ""
    else:
        st.session_state.login_error = True


# --- 1. Basit Giriş Ekranı ---
if not st.session_state.authenticated:
    _, mid_col, _ = st.columns([1.2, 2.0, 1.2])
    with mid_col:
        st.markdown(
            f"""
            <div class="login-wrap">
                <div class="login-box">
                    <div class="logo-badge" style="margin:0 auto 12px auto;">{SVG_PAW}</div>
                    <div class="app-title">Giriş</div>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

        st.text_input(
            "Erişim Kodu",
            key="access_code_input",
            type="default",
            autocomplete="off",
            placeholder="Şifreyi giriniz...",
            label_visibility="collapsed",
            on_change=try_login,
        )

        if st.button(
            "Giriş Yap",
            key="btn_login",
            use_container_width=True,
            icon=":material/login:",
        ):
            try_login()
            if st.session_state.authenticated:
                st.rerun()

        if st.session_state.login_error:
            st.error("Hatalı şifre.")

    st.stop()


# --- 2. Giriş Sonrası Temiz Yüklenme (Loading) Ekranı ---
if st.session_state.is_loading_panel:
    placeholder = st.empty()
    placeholder.markdown(
        f"""
        <div class="loading-card">
            <div class="logo-badge" style="margin:0 auto;">{SVG_PAW}</div>
            <div class="spinner-ring"></div>
            <div style="font-size:17px; font-weight:700; color:var(--text-color);">
                Kontrol Paneli Hazırlanıyor
            </div>
            <div class="muted-desc">
                İletişim sunucusuna bağlanılıyor...
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
    mgr = get_mqtt_manager(MQTT_BROKER, MQTT_PORT, TOPIC_PREFIX)
    mgr.send_command("durum")
    time.sleep(0.55)
    st.session_state.is_loading_panel = False
    placeholder.empty()
    st.rerun()


# --- 3. Ana Kontrol Paneli ---
manager = get_mqtt_manager(MQTT_BROKER, MQTT_PORT, TOPIC_PREFIX)

header_col, logout_col = st.columns([4.8, 1.0], vertical_alignment="center")
with header_col:
    st.markdown(
        f"""
        <div class="header-box">
            <div class="logo-badge">{SVG_PAW}</div>
            <h2 class="app-title">Akıllı Mama &amp; Su Kabı</h2>
        </div>
        """,
        unsafe_allow_html=True,
    )
with logout_col:
    if st.button(
        "Çıkış",
        key="btn_logout",
        use_container_width=True,
        icon=":material/logout:",
    ):
        st.session_state.authenticated = False
        st.session_state.is_loading_panel = False
        st.rerun()


@st.fragment(run_every="2s")
def render_dashboard():
    state = manager.snapshot()
    is_open = state["kapak"] == "acik"
    is_water_on = state["su"] == "acik"

    if state["broker_connected"]:
        server_pill = (
            '<span class="status-pill pill-green">'
            '<span class="pill-dot" style="background:#10B981;"></span>'
            'İletişim sunucusu bağlı'
            '</span>'
        )
    else:
        server_pill = (
            '<span class="status-pill pill-amber">'
            '<span class="pill-dot" style="background:#F59E0B;"></span>'
            'Bağlanılıyor...'
            '</span>'
        )

    if state["device_online"] == "online":
        device_pill = (
            '<span class="status-pill pill-green">'
            '<span class="pill-dot" style="background:#10B981;"></span>'
            'Cihaz Çevrimiçi'
            '</span>'
        )
    elif state["device_online"] == "offline":
        device_pill = (
            '<span class="status-pill pill-red">'
            '<span class="pill-dot" style="background:#EF4444;"></span>'
            'Cihaz Çevrimdışı'
            '</span>'
        )
    else:
        device_pill = (
            '<span class="status-pill pill-amber">'
            '<span class="pill-dot" style="background:#F59E0B;"></span>'
            'Cihaz Bekleniyor'
            '</span>'
        )

    # Tek Parça Durum Çubuğu (Rozetler Solda, Yenile Sağda Aynı Hizada)
    with st.container(border=True, key="status_bar_container"):
        pills_col, refresh_col = st.columns([4.8, 1.0], vertical_alignment="center")
        with pills_col:
            st.markdown(
                f'<div class="pills-wrap">{server_pill}{device_pill}</div>',
                unsafe_allow_html=True,
            )
        with refresh_col:
            if st.button(
                "Yenile",
                key="btn_refresh",
                use_container_width=True,
                icon=":material/refresh:",
            ):
                manager.send_command("durum")
                time.sleep(0.3)
                st.rerun()

    # --- YAN YANA 2 KONTROL PANELİ: SOLDA MAMA KABI, SAĞDA SU KABI ---
    food_col, water_col = st.columns(2, gap="large")

    # ================= SOL KOLON: MAMA KABI =================
    with food_col:
        card_key = "status_card_open" if is_open else "status_card_closed"
        title_color = "#10B981" if is_open else "#F59E0B"
        title_text = "KAPAK AÇIK" if is_open else "KAPAK KAPALI"
        desc_text = (
            f"Mama kapağı şu an açık ({state['aci']}°). Kapatmak için kilide dokunun."
            if is_open
            else f"Mama kapağı şu an kapalı ({state['aci']}°). Açmak için kilide dokunun."
        )

        with st.container(border=True, key=card_key):
            st.markdown(
                '<div class="muted-label" style="text-align:center; margin-bottom:10px;">MAMA KABI DURUMU</div>',
                unsafe_allow_html=True,
            )

            lock_key = "btn_lock_open" if is_open else "btn_lock_closed"
            lock_icon = ":material/lock_open:" if is_open else ":material/lock:"
            if st.button(
                "",
                key=lock_key,
                icon=lock_icon,
                help="Kapağı açmak veya kapatmak için tıklayın",
            ):
                manager.send_command("kapat" if is_open else "ac")
                time.sleep(0.35)
                st.rerun()

            st.markdown(
                f"""
                <div style="text-align:center;">
                    <div style="font-size:23px; font-weight:800; color:{title_color}; letter-spacing:0.6px; margin-top:4px;">
                        {title_text}
                    </div>
                    <div class="muted-desc">{desc_text}</div>
                    <div class="metrics-bar">
                        <span class="metric-item">{SVG_CHIP} Servo: <b>{state['aci']}°</b> ({'Açık' if is_open else 'Kapalı'})</span>
                        <span class="metric-divider"></span>
                        <span class="metric-item">{SVG_CLOCK} Son: <b>{state['food_last_updated']}</b></span>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

        st.markdown(
            '<div class="muted-label" style="margin:4px 0 8px 4px;">MAMA KONTROLÜ</div>',
            unsafe_allow_html=True,
        )

        f1, f2 = st.columns(2)
        with f1:
            open_key = "btn_open_active" if is_open else "btn_open_idle"
            if st.button(
                "KAPAĞI AÇ",
                key=open_key,
                use_container_width=True,
                icon=":material/lock_open:",
            ):
                manager.send_command("ac")
                time.sleep(0.35)
                st.rerun()

        with f2:
            close_key = "btn_close_active" if not is_open else "btn_close_idle"
            if st.button(
                "KAPAĞI KAPAT",
                key=close_key,
                use_container_width=True,
                icon=":material/lock:",
            ):
                manager.send_command("kapat")
                time.sleep(0.35)
                st.rerun()

        active_portion = get_active_portion()
        feed_btn_col, feed_arrow_col = st.columns([4.7, 1.0], vertical_alignment="center")
        with feed_btn_col:
            if st.button(
                f"{active_portion} PORSİYON MAMA DÖK ({active_portion} sn)",
                key="btn_feed",
                use_container_width=True,
                icon=":material/restaurant:",
            ):
                manager.send_command(f"besle:{active_portion}")
                time.sleep(0.35)
                st.rerun()
        with feed_arrow_col:
            arrow_icon = (
                ":material/keyboard_arrow_up:"
                if st.session_state.portion_dropdown_open
                else ":material/keyboard_arrow_down:"
            )
            if st.button(
                "",
                key="btn_portion_toggle",
                use_container_width=True,
                icon=arrow_icon,
                help="Porsiyon ayarlarını aç / kapat",
            ):
                st.session_state.portion_dropdown_open = (
                    not st.session_state.portion_dropdown_open
                )
                st.rerun()

        if st.session_state.portion_dropdown_open:
            with st.container(border=True, key="portion_panel"):
                st.markdown(
                    '<div class="muted-label" style="margin-bottom:10px;">PORSİYON AYARI (SANİYE)</div>',
                    unsafe_allow_html=True,
                )
                cb1, cb2, cb3, cb4 = st.columns(4)
                with cb1:
                    st.checkbox(
                        "1",
                        key="cb_portion_1",
                        on_change=select_portion,
                        args=("1",),
                    )
                with cb2:
                    st.checkbox(
                        "3",
                        key="cb_portion_3",
                        on_change=select_portion,
                        args=("3",),
                    )
                with cb3:
                    st.checkbox(
                        "5",
                        key="cb_portion_5",
                        on_change=select_portion,
                        args=("5",),
                    )
                with cb4:
                    st.checkbox(
                        "Diğer",
                        key="cb_portion_other",
                        on_change=select_portion,
                        args=("other",),
                    )

                if st.session_state.portion_preset == "other":
                    st.number_input(
                        "Özel Porsiyon / Süre (Saniye: 1 - 10)",
                        min_value=1,
                        max_value=10,
                        step=1,
                        key="portion_custom",
                    )

    # ================= SAĞ KOLON: SU KABI (POMPA) =================
    with water_col:
        w_card_key = "water_card_open" if is_water_on else "water_card_closed"
        w_title_color = "#38BDF8" if is_water_on else "#94A3B8"
        w_title_text = "SU POMPASI AÇIK" if is_water_on else "SU POMPASI KAPALI"
        w_desc_text = (
            "Su pompası çalışıyor (Emniyet: max 30 sn). Durdurmak için dokunun."
            if is_water_on
            else "Su pompası beklemede. Başlatmak için su damlasına dokunun."
        )

        with st.container(border=True, key=w_card_key):
            st.markdown(
                '<div class="muted-label" style="text-align:center; margin-bottom:10px;">SU KABI DURUMU</div>',
                unsafe_allow_html=True,
            )

            w_toggle_key = (
                "btn_water_toggle_open" if is_water_on else "btn_water_toggle_closed"
            )
            if st.button(
                "",
                key=w_toggle_key,
                icon=":material/water_drop:",
                help="Su pompasını açmak veya kapatmak için tıklayın",
            ):
                manager.send_command("su_kapat" if is_water_on else "su_ac")
                time.sleep(0.35)
                st.rerun()

            st.markdown(
                f"""
                <div style="text-align:center;">
                    <div style="font-size:23px; font-weight:800; color:{w_title_color}; letter-spacing:0.6px; margin-top:4px;">
                        {w_title_text}
                    </div>
                    <div class="muted-desc">{w_desc_text}</div>
                    <div class="metrics-bar">
                        <span class="metric-item">{SVG_DROP} Pompa: <b>{'Aktif' if is_water_on else 'Kapalı'}</b> (Max 30 sn)</span>
                        <span class="metric-divider"></span>
                        <span class="metric-item">{SVG_CLOCK} Son: <b>{state['water_last_updated']}</b></span>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

        st.markdown(
            '<div class="muted-label" style="margin:4px 0 8px 4px;">SU KONTROLÜ</div>',
            unsafe_allow_html=True,
        )

        w1, w2 = st.columns(2)
        with w1:
            w_open_key = (
                "btn_water_open_active" if is_water_on else "btn_water_open_idle"
            )
            if st.button(
                "SUYU AÇ",
                key=w_open_key,
                use_container_width=True,
                icon=":material/water_drop:",
            ):
                manager.send_command("su_ac")
                time.sleep(0.35)
                st.rerun()

        with w2:
            w_close_key = (
                "btn_water_close_active" if not is_water_on else "btn_water_close_idle"
            )
            if st.button(
                "SUYU KAPAT",
                key=w_close_key,
                use_container_width=True,
                icon=":material/stop_circle:",
            ):
                manager.send_command("su_kapat")
                time.sleep(0.35)
                st.rerun()

        active_water_sn = get_active_water_seconds()
        water_btn_col, water_arrow_col = st.columns(
            [4.7, 1.0], vertical_alignment="center"
        )
        with water_btn_col:
            if st.button(
                f"SU VER ({active_water_sn} Saniye)",
                key="btn_water_dose",
                use_container_width=True,
                icon=":material/opacity:",
            ):
                manager.send_command(f"su_ver:{active_water_sn}")
                time.sleep(0.35)
                st.rerun()
        with water_arrow_col:
            w_arrow_icon = (
                ":material/keyboard_arrow_up:"
                if st.session_state.water_dropdown_open
                else ":material/keyboard_arrow_down:"
            )
            if st.button(
                "",
                key="btn_water_toggle_arrow",
                use_container_width=True,
                icon=w_arrow_icon,
                help="Su süresi ayarlarını aç / kapat",
            ):
                st.session_state.water_dropdown_open = (
                    not st.session_state.water_dropdown_open
                )
                st.rerun()

        if st.session_state.water_dropdown_open:
            with st.container(border=True, key="water_panel"):
                st.markdown(
                    '<div class="muted-label" style="margin-bottom:10px;">SU SÜRESİ AYARI (SANİYE)</div>',
                    unsafe_allow_html=True,
                )
                wc1, wc2, wc3, wc4 = st.columns(4)
                with wc1:
                    st.checkbox(
                        "2",
                        key="cb_water_2",
                        on_change=select_water,
                        args=("2",),
                    )
                with wc2:
                    st.checkbox(
                        "5",
                        key="cb_water_5",
                        on_change=select_water,
                        args=("5",),
                    )
                with wc3:
                    st.checkbox(
                        "10",
                        key="cb_water_10",
                        on_change=select_water,
                        args=("10",),
                    )
                with wc4:
                    st.checkbox(
                        "Diğer",
                        key="cb_water_other",
                        on_change=select_water,
                        args=("other",),
                    )

                if st.session_state.water_preset == "other":
                    st.number_input(
                        "Özel Süre (Saniye: 1 - 30)",
                        min_value=1,
                        max_value=30,
                        step=1,
                        key="water_custom",
                    )


render_dashboard()
