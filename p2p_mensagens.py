"""
P2P Mensagens - Rede Local
Envia alertas/recados em pop-up para outros computadores na rede.
Requer: pip install pystray pillow
"""

import tkinter as tk
from tkinter import ttk, scrolledtext
import socket
import threading
import queue
import time
import os
import json
import sys
import logging
from datetime import datetime
from pathlib import Path

# ── Pystray (bandeja do sistema) ─────────────────────────────────────────────
try:
    import pystray
    from PIL import Image, ImageDraw, ImageFont
    TRAY_AVAILABLE = True
except ImportError:
    TRAY_AVAILABLE = False

# ── Configurações ─────────────────────────────────────────────────────────────
TCP_PORT   = 5555
UDP_PORT   = 5556
DISC_INTERVAL = 10          # segundos entre broadcasts de descoberta
PEER_TIMEOUT  = 60          # segundos sem anúncio → remover peer
HISTORY_FILE  = Path(os.environ.get("APPDATA", ".")) / "P2PMensagens" / "historico.json"

logging.basicConfig(level=logging.DEBUG,
                    format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("P2P")

#  BACKEND
class P2PBackend:
    def __init__(self, name: str, ui_queue: queue.Queue):
        self.name       = name
        self.ui_queue   = ui_queue
        self.own_ip     = self._get_local_ip()
        self.peers: dict[str, dict] = {}   # ip → {name, last_seen}
        self._lock      = threading.Lock()
        self._running   = False
        self._tcp_sock  = None
        self._udp_sock  = None

    # ── IP local ──────────────────────────────────────────────────────────────
    @staticmethod
    def _get_local_ip() -> str:
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.settimeout(1)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            return socket.gethostbyname(socket.gethostname())

    # ── Iniciar serviços ───────────────────────────────────────────────────────
    def start(self):
        if self._running:
            return
        self._running = True

        # TCP
        self._tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            self._tcp_sock.bind(("", TCP_PORT))
        except OSError as e:
            self.ui_queue.put(("error", f"Porta TCP {TCP_PORT} já em uso: {e}"))
            self._running = False
            return
        self._tcp_sock.listen(10)
        self._tcp_sock.settimeout(1.0)

        # UDP
        self._udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        try:
            self._udp_sock.bind(("", UDP_PORT))
        except OSError as e:
            self.ui_queue.put(("error", f"Porta UDP {UDP_PORT} já em uso: {e}"))
            self._running = False
            return
        self._udp_sock.settimeout(1.0)

        threading.Thread(target=self._tcp_listener,  daemon=True, name="tcp-listen").start()
        threading.Thread(target=self._udp_listener,  daemon=True, name="udp-listen").start()
        threading.Thread(target=self._broadcaster,   daemon=True, name="udp-broadcast").start()
        threading.Thread(target=self._peer_janitor,  daemon=True, name="peer-janitor").start()

        self.broadcast_presence()
        self.ui_queue.put(("started", self.own_ip))

    # ── Parar serviços ────────────────────────────────────────────────────────
    def stop(self):
        self._running = False
        time.sleep(1.2)
        try:
            if self._tcp_sock:
                self._tcp_sock.close()
            if self._udp_sock:
                self._udp_sock.close()
        except Exception:
            pass

    # ── Enviar mensagem TCP ───────────────────────────────────────────────────
    def send_message(self, dest_ip: str, msg: str) -> bool:
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(5)
            s.connect((dest_ip, TCP_PORT))
            payload = json.dumps({"from": self.name, "msg": msg}).encode("utf-8")
            s.sendall(payload)
            s.close()
            return True
        except Exception as e:
            self.ui_queue.put(("send_error", dest_ip, str(e)))
            return False

    # ── Broadcast UDP de presença ─────────────────────────────────────────────
    def broadcast_presence(self):
        if self._udp_sock and self._running:
            try:
                pkt = json.dumps({"type": "P2P_DISC", "ip": self.own_ip, "name": self.name}).encode()
                self._udp_sock.sendto(pkt, ("<broadcast>", UDP_PORT))
            except Exception as e:
                log.warning("Broadcast falhou: %s", e)

    # ── Thread: ouvir TCP ─────────────────────────────────────────────────────
    def _tcp_listener(self):
        while self._running:
            try:
                conn, addr = self._tcp_sock.accept()
                threading.Thread(target=self._handle_tcp, args=(conn, addr),
                                 daemon=True).start()
            except socket.timeout:
                continue
            except OSError:
                break

    def _handle_tcp(self, conn, addr):
        try:
            conn.settimeout(5)
            data = b""
            while True:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                data += chunk
                if len(data) > 65536:   # limite 64 KB
                    break
            if data:
                payload = json.loads(data.decode("utf-8"))
                sender  = payload.get("from", addr[0])
                msg     = payload.get("msg", "").strip()
                if msg:
                    self.ui_queue.put(("recv", sender, addr[0], msg))
        except Exception as e:
            log.debug("_handle_tcp erro: %s", e)
        finally:
            conn.close()

    # ── Thread: ouvir UDP ─────────────────────────────────────────────────────
    def _udp_listener(self):
        while self._running:
            try:
                data, addr = self._udp_sock.recvfrom(2048)
                payload = json.loads(data.decode("utf-8"))
                if payload.get("type") != "P2P_DISC":
                    continue
                disc_ip   = payload.get("ip", addr[0])
                disc_name = payload.get("name", disc_ip)
                # ignorar próprio anúncio
                if disc_ip == self.own_ip:
                    continue
                with self._lock:
                    changed = disc_ip not in self.peers or self.peers[disc_ip]["name"] != disc_name
                    self.peers[disc_ip] = {"name": disc_name, "last_seen": time.time()}
                if changed:
                    self.ui_queue.put(("peers_update",))
            except socket.timeout:
                continue
            except Exception as e:
                log.debug("_udp_listener erro: %s", e)

    # ── Thread: broadcaster periódico ────────────────────────────────────────
    def _broadcaster(self):
        while self._running:
            for _ in range(DISC_INTERVAL * 10):
                if not self._running:
                    return
                time.sleep(0.1)
            self.broadcast_presence()

    # ── Thread: remover peers inativos ────────────────────────────────────────
    def _peer_janitor(self):
        while self._running:
            time.sleep(15)
            now = time.time()
            with self._lock:
                expired = [ip for ip, info in self.peers.items()
                           if now - info["last_seen"] > PEER_TIMEOUT]
                for ip in expired:
                    del self.peers[ip]
            if expired:
                self.ui_queue.put(("peers_update",))

    # ── Snapshot dos peers ────────────────────────────────────────────────────
    def get_peers(self) -> list[tuple[str, str]]:
        """Retorna lista [(ip, nome)] ordenada por nome."""
        with self._lock:
            return sorted(self.peers.items(), key=lambda x: x[1]["name"].lower())


# ══════════════════════════════════════════════════════════════════════════════
#  INTERFACE GRÁFICA
# ══════════════════════════════════════════════════════════════════════════════
class App:
    # ── Paleta ────────────────────────────────────────────────────────────────
    BG       = "#1a1d2e"
    PANEL    = "#252840"
    ACCENT   = "#5c6bc0"
    ACCENT2  = "#26a69a"
    TEXT     = "#e8eaf6"
    SUBTEXT  = "#9fa8da"
    SENT     = "#1de9b6"
    RECV     = "#ff8a65"
    ERROR    = "#ef5350"
    SUCCESS  = "#66bb6a"

    def __init__(self):
        self.backend: P2PBackend | None = None
        self.ui_queue = queue.Queue()
        self._peer_ip_map: dict[str, str] = {}   # "Nome (IP)" → ip
        self._history: list[dict] = []
        self._tray_icon = None
        self._popup_queue: list[tuple[str,str,str]] = []

        self._load_history()
        self._build_gui()

    # ── Histórico em disco ────────────────────────────────────────────────────
    def _load_history(self):
        try:
            HISTORY_FILE.parent.mkdir(parents=True, exist_ok=True)
            if HISTORY_FILE.exists():
                with open(HISTORY_FILE, "r", encoding="utf-8") as f:
                    self._history = json.load(f)
        except Exception:
            self._history = []

    def _save_history(self):
        try:
            with open(HISTORY_FILE, "w", encoding="utf-8") as f:
                json.dump(self._history[-500:], f, ensure_ascii=False, indent=2)
        except Exception as e:
            log.warning("Falha ao salvar histórico: %s", e)

    def _add_history(self, direction, who, msg):
        entry = {"ts": datetime.now().strftime("%d/%m/%Y %H:%M:%S"),
                 "dir": direction, "who": who, "msg": msg}
        self._history.append(entry)
        self._save_history()
        return entry

    # ── Construção da GUI ─────────────────────────────────────────────────────
    def _build_gui(self):
        self.root = tk.Tk()
        self.root.title("P2P Mensagens")
        self.root.geometry("760x620")
        self.root.minsize(600, 480)
        self.root.configure(bg=self.BG)
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)

        self._style()
        self._header()
        self._setup_frame()
        self._chat_frame()
        self._send_frame()
        self._status_bar()

        # carregar histórico salvo no log
        for e in self._history[-100:]:
            self._append_log_direct(e)

    def _style(self):
        s = ttk.Style()
        s.theme_use("clam")
        s.configure("TCombobox",
                    fieldbackground=self.PANEL,
                    background=self.PANEL,
                    foreground=self.TEXT,
                    selectbackground=self.ACCENT,
                    selectforeground=self.TEXT,
                    arrowcolor=self.SUBTEXT)
        s.map("TCombobox", fieldbackground=[("readonly", self.PANEL)])

    def _header(self):
        hdr = tk.Frame(self.root, bg=self.ACCENT, height=54)
        hdr.pack(fill=tk.X)
        hdr.pack_propagate(False)
        tk.Label(hdr, text="📡  P2P Mensagens", bg=self.ACCENT, fg="white",
                 font=("Segoe UI", 15, "bold")).pack(side=tk.LEFT, padx=18, pady=10)
        self._ip_lbl = tk.Label(hdr, text="IP: —", bg=self.ACCENT, fg="#c5cae9",
                                font=("Segoe UI", 9))
        self._ip_lbl.pack(side=tk.RIGHT, padx=14)

    def _setup_frame(self):
        frm = tk.Frame(self.root, bg=self.PANEL, pady=10, padx=16)
        frm.pack(fill=tk.X, padx=12, pady=(10, 4))

        tk.Label(frm, text="Seu nome:", bg=self.PANEL, fg=self.SUBTEXT,
                 font=("Segoe UI", 9)).grid(row=0, column=0, sticky="w")
        self.name_var = tk.StringVar()
        self._name_entry = tk.Entry(frm, textvariable=self.name_var, width=22,
                                    bg=self.BG, fg=self.TEXT, insertbackground=self.TEXT,
                                    relief=tk.FLAT, font=("Segoe UI", 10),
                                    highlightthickness=1, highlightbackground=self.ACCENT)
        self._name_entry.grid(row=0, column=1, padx=(6,12))

        self._start_btn = tk.Button(frm, text="▶  Iniciar",
                                    command=self._start,
                                    bg=self.ACCENT2, fg="white",
                                    activebackground="#1de9b6",
                                    relief=tk.FLAT, font=("Segoe UI", 9, "bold"),
                                    padx=14, pady=4, cursor="hand2")
        self._start_btn.grid(row=0, column=2)

        self._refresh_btn = tk.Button(frm, text="🔄 Atualizar peers",
                                      command=self._refresh,
                                      state=tk.DISABLED,
                                      bg=self.PANEL, fg=self.SUBTEXT,
                                      activebackground=self.ACCENT,
                                      relief=tk.FLAT, font=("Segoe UI", 9),
                                      padx=10, pady=4, cursor="hand2")
        self._refresh_btn.grid(row=0, column=3, padx=(8, 0))

    def _chat_frame(self):
        frm = tk.Frame(self.root, bg=self.BG)
        frm.pack(fill=tk.BOTH, expand=True, padx=12, pady=4)

        self._log = scrolledtext.ScrolledText(
            frm, bg=self.PANEL, fg=self.TEXT,
            font=("Consolas", 9), relief=tk.FLAT,
            insertbackground=self.TEXT,
            selectbackground=self.ACCENT,
            state=tk.NORMAL, wrap=tk.WORD)
        self._log.pack(fill=tk.BOTH, expand=True)

        # tags de cor
        self._log.tag_config("sent",      foreground=self.SENT)
        self._log.tag_config("recv",      foreground=self.RECV)
        self._log.tag_config("system",    foreground=self.SUBTEXT)
        self._log.tag_config("error",     foreground=self.ERROR)
        self._log.tag_config("timestamp", foreground="#546e7a")

        btn_row = tk.Frame(frm, bg=self.BG)
        btn_row.pack(fill=tk.X, pady=(4, 0))
        tk.Button(btn_row, text="🗑 Limpar exibição",
                  command=lambda: self._log.delete("1.0", tk.END),
                  bg=self.BG, fg=self.SUBTEXT, relief=tk.FLAT,
                  font=("Segoe UI", 8), cursor="hand2").pack(side=tk.RIGHT)

    def _send_frame(self):
        frm = tk.Frame(self.root, bg=self.PANEL, pady=10, padx=16)
        frm.pack(fill=tk.X, padx=12, pady=(4, 0))
        frm.columnconfigure(1, weight=1)

        tk.Label(frm, text="Destino:", bg=self.PANEL, fg=self.SUBTEXT,
                 font=("Segoe UI", 9)).grid(row=0, column=0, sticky="w")
        self._dest_var = tk.StringVar()
        self._dest_combo = ttk.Combobox(frm, textvariable=self._dest_var,
                                        width=30, state="disabled",
                                        font=("Segoe UI", 9))
        self._dest_combo.grid(row=0, column=1, sticky="ew", padx=(6, 12))

        tk.Label(frm, text="ou IP:", bg=self.PANEL, fg=self.SUBTEXT,
                 font=("Segoe UI", 9)).grid(row=0, column=2, sticky="w")
        self._manual_ip = tk.Entry(frm, width=16, bg=self.BG, fg=self.TEXT,
                                   insertbackground=self.TEXT, relief=tk.FLAT,
                                   font=("Segoe UI", 9),
                                   highlightthickness=1,
                                   highlightbackground=self.ACCENT)
        self._manual_ip.grid(row=0, column=3, padx=(4, 12))

        tk.Label(frm, text="Mensagem:", bg=self.PANEL, fg=self.SUBTEXT,
                 font=("Segoe UI", 9)).grid(row=1, column=0, sticky="w", pady=(8, 0))
        self._msg_var = tk.StringVar()
        self._msg_entry = tk.Entry(frm, textvariable=self._msg_var,
                                   bg=self.BG, fg=self.TEXT,
                                   insertbackground=self.TEXT,
                                   relief=tk.FLAT, font=("Segoe UI", 10),
                                   highlightthickness=1,
                                   highlightbackground=self.ACCENT)
        self._msg_entry.grid(row=1, column=1, columnspan=3, sticky="ew",
                             padx=(6, 12), pady=(8, 0))
        self._msg_entry.bind("<Return>", lambda e: self._send())

        self._send_btn = tk.Button(frm, text="✉  Enviar Recado",
                                   command=self._send,
                                   state=tk.DISABLED,
                                   bg=self.ACCENT, fg="white",
                                   activebackground="#7986cb",
                                   relief=tk.FLAT,
                                   font=("Segoe UI", 10, "bold"),
                                   padx=16, pady=6, cursor="hand2")
        self._send_btn.grid(row=0, column=4, rowspan=2, padx=(0, 0), sticky="ns")

    def _status_bar(self):
        self._status_var = tk.StringVar(value="Aguardando configuração…")
        bar = tk.Label(self.root, textvariable=self._status_var,
                       bg="#111320", fg=self.SUBTEXT,
                       font=("Segoe UI", 8), anchor="w", padx=10)
        bar.pack(fill=tk.X, side=tk.BOTTOM)

    # ── Ações ─────────────────────────────────────────────────────────────────
    def _start(self):
        name = self.name_var.get().strip()
        if not name:
            self._flash_entry(self._name_entry)
            self._status_var.set("⚠ Insira seu nome antes de iniciar.")
            return

        self.backend = P2PBackend(name, self.ui_queue)
        self.backend.start()

        self._start_btn.config(state=tk.DISABLED)
        self._name_entry.config(state="readonly")
        self.root.after(100, self._poll_queue)

    def _refresh(self):
        if self.backend:
            self.backend.broadcast_presence()
            self._status_var.set("🔄 Broadcast de descoberta enviado.")

    def _send(self):
        dest_label = self._dest_var.get().strip()
        manual_ip  = self._manual_ip.get().strip()

        if dest_label and dest_label in self._peer_ip_map:
            dest_ip = self._peer_ip_map[dest_label]
            dest_name = dest_label.split(" (")[0]
        elif manual_ip:
            dest_ip   = manual_ip
            dest_name = manual_ip
        else:
            self._status_var.set("⚠ Selecione um destino ou insira um IP manual.")
            return

        msg = self._msg_var.get().strip()
        if not msg:
            self._flash_entry(self._msg_entry)
            return

        if self.backend.send_message(dest_ip, msg):
            ts = datetime.now().strftime("%H:%M:%S")
            self._append_log(ts, "sent", f"Eu → {dest_name}", msg)
            self._add_history("sent", dest_name, msg)
            self._msg_var.set("")
            self._status_var.set(f"✓ Recado enviado para {dest_name}.")
        # erros chegam via ui_queue

    # ── Poll da fila da UI ────────────────────────────────────────────────────
    def _poll_queue(self):
        try:
            while True:
                event = self.ui_queue.get_nowait()
                etype = event[0]

                if etype == "started":
                    ip = event[1]
                    self._ip_lbl.config(text=f"IP: {ip}")
                    self._status_var.set(f"✅ Rodando em {ip}  •  TCP:{TCP_PORT}  UDP:{UDP_PORT}")
                    self._send_btn.config(state=tk.NORMAL)
                    self._refresh_btn.config(state=tk.NORMAL)
                    self._dest_combo.config(state="readonly")
                    self._append_log_sys("Sistema iniciado. Aguardando peers e mensagens…")
                    if TRAY_AVAILABLE:
                        self._setup_tray()
                        self.root.withdraw()

                elif etype == "recv":
                    _, sender, ip, msg = event
                    ts = datetime.now().strftime("%H:%M:%S")
                    label = f"{sender} ({ip})"
                    self._append_log(ts, "recv", label, msg)
                    self._add_history("recv", sender, msg)
                    # pop-up agendado fora da thread de rede
                    self._popup_queue.append((sender, ip, msg))
                    self.root.after(10, self._show_next_popup)

                elif etype == "peers_update":
                    self._update_peers_combo()

                elif etype in ("error", "send_error"):
                    msg_err = event[1] if etype == "error" else f"Falha ao enviar para {event[1]}: {event[2]}"
                    self._append_log_sys(f"⚠ {msg_err}", tag="error")
                    self._status_var.set(f"⚠ {msg_err}")

        except queue.Empty:
            pass
        self.root.after(80, self._poll_queue)

    # ── Pop-up de alerta (sem bloquear) ───────────────────────────────────────
    def _show_next_popup(self):
        if not self._popup_queue:
            return
        sender, ip, msg = self._popup_queue.pop(0)

        popup = tk.Toplevel(self.root)
        popup.title("📩 Novo Recado")
        popup.configure(bg=self.BG)
        popup.resizable(False, False)
        popup.attributes("-topmost", True)

        # posicionar canto inferior direito
        sw = popup.winfo_screenwidth()
        sh = popup.winfo_screenheight()
        popup.geometry(f"360x160+{sw-380}+{sh-200}")

        tk.Label(popup, text=f"📨  Recado de {sender}",
                 bg=self.ACCENT, fg="white",
                 font=("Segoe UI", 11, "bold"),
                 anchor="w", padx=12).pack(fill=tk.X)
        tk.Label(popup, text=f"IP: {ip}",
                 bg=self.BG, fg=self.SUBTEXT,
                 font=("Segoe UI", 8), padx=12).pack(anchor="w")

        txt = tk.Text(popup, bg=self.PANEL, fg=self.TEXT,
                      font=("Segoe UI", 10), relief=tk.FLAT,
                      height=3, wrap=tk.WORD, padx=10, pady=8)
        txt.insert("1.0", msg)
        txt.config(state=tk.DISABLED)
        txt.pack(fill=tk.X, padx=10, pady=6)

        btn_row = tk.Frame(popup, bg=self.BG)
        btn_row.pack(fill=tk.X, padx=10, pady=(0, 8))
        tk.Button(btn_row, text="✓ OK",
                  command=popup.destroy,
                  bg=self.ACCENT2, fg="white",
                  relief=tk.FLAT, font=("Segoe UI", 9, "bold"),
                  padx=20, pady=4, cursor="hand2").pack(side=tk.RIGHT)

        # auto-fechar após 30 s
        popup.after(30000, lambda: popup.destroy() if popup.winfo_exists() else None)

        # se há mais pop-ups pendentes, mostrar o próximo 500 ms depois
        if self._popup_queue:
            self.root.after(500, self._show_next_popup)

    # ── Atualizar combo de destinos ───────────────────────────────────────────
    def _update_peers_combo(self):
        if not self.backend:
            return
        peers = self.backend.get_peers()
        self._peer_ip_map = {f"{info['name']} ({ip})": ip for ip, info in peers}
        labels = list(self._peer_ip_map.keys())
        self._dest_combo["values"] = labels
        n = len(labels)
        self._status_var.set(f"🌐 {n} peer{'s' if n!=1 else ''} encontrado{'s' if n!=1 else ''}: "
                             + ", ".join(info["name"] for _, info in peers))

    # ── Log helpers ───────────────────────────────────────────────────────────
    def _append_log(self, ts: str, tag: str, who: str, msg: str):
        self._log.insert(tk.END, f"[{ts}] ", "timestamp")
        self._log.insert(tk.END, f"{who}: ", tag)
        self._log.insert(tk.END, f"{msg}\n")
        self._log.see(tk.END)

    def _append_log_sys(self, msg: str, tag="system"):
        ts = datetime.now().strftime("%H:%M:%S")
        self._log.insert(tk.END, f"[{ts}] ", "timestamp")
        self._log.insert(tk.END, f"{msg}\n", tag)
        self._log.see(tk.END)

    def _append_log_direct(self, entry: dict):
        ts  = entry.get("ts", "")
        who = entry.get("who", "?")
        msg = entry.get("msg", "")
        tag = "sent" if entry.get("dir") == "sent" else "recv"
        prefix = "Eu →" if tag == "sent" else "←"
        self._log.insert(tk.END, f"[{ts}] ", "timestamp")
        self._log.insert(tk.END, f"{prefix} {who}: ", tag)
        self._log.insert(tk.END, f"{msg}\n")

    # ── System tray ───────────────────────────────────────────────────────────
    def _setup_tray(self):
        def _make_icon():
            img = Image.new("RGBA", (64, 64), (0, 0, 0, 0))
            d   = ImageDraw.Draw(img)
            d.ellipse([2, 2, 62, 62], fill="#5c6bc0")
            try:
                fnt = ImageFont.truetype("seguisb.ttf", 22)
            except Exception:
                fnt = ImageFont.load_default()
            d.text((14, 18), "P2P", fill="white", font=fnt)
            return img

        def _show(icon, _):
            self.root.deiconify()
            self.root.lift()

        def _quit(icon, _):
            icon.stop()
            self._quit_app()

        img  = _make_icon()
        menu = pystray.Menu(pystray.MenuItem("Mostrar", _show),
                            pystray.MenuItem("Sair",    _quit))
        self._tray_icon = pystray.Icon("P2PMensagens", img,
                                       "P2P Mensagens", menu)
        threading.Thread(target=self._tray_icon.run,
                         daemon=True, name="tray").start()

    # ── Fechar aplicação ──────────────────────────────────────────────────────
    def _on_close(self):
        if TRAY_AVAILABLE and self.backend and self._tray_icon:
            self.root.withdraw()   # minimizar para bandeja
        else:
            self._quit_app()

    def _quit_app(self):
        if self.backend:
            self.backend.stop()
        try:
            self.root.quit()
            self.root.destroy()
        except Exception:
            pass
        sys.exit(0)

    # ── Utilitários visuais ───────────────────────────────────────────────────
    def _flash_entry(self, widget):
        orig = widget.cget("highlightbackground")
        widget.config(highlightbackground=self.ERROR)
        self.root.after(600, lambda: widget.config(highlightbackground=self.ACCENT))

    # ── Executar ──────────────────────────────────────────────────────────────
    def run(self):
        self.root.mainloop()


# ══════════════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    App().run()
