#!/bin/bash
# ============================================================
# start_tmux.sh
# Menjalankan Redis, Webhook, Worker di tmux window terpisah.
#
# Pemakaian:
#   ./start_tmux.sh          # start semua & attach
#   ./start_tmux.sh stop     # stop semua
#   ./start_tmux.sh status   # cek status
# ============================================================

set -e

SRC_DIR="/opt/livekit-DN/telp_experimental/src"
VENV_PY="/opt/livekit-DN/telp_experimental/venv/bin/python"
SESSION="livekit"

case "${1:-start}" in
    start)
        # Pastikan Redis jalan
        if ! redis-cli ping >/dev/null 2>&1; then
            echo "Menyalakan Redis..."
            systemctl start redis-server 2>/dev/null \
                || service redis-server start 2>/dev/null \
                || true
            sleep 1
        fi

        if redis-cli ping >/dev/null 2>&1; then
            echo "✓ Redis OK"
        else
            echo "✗ Redis gagal dinyalakan. Cek: systemctl status redis-server"
            exit 1
        fi

        # Kalau session sudah ada, langsung attach
        if tmux has-session -t "$SESSION" 2>/dev/null; then
            echo "Session '$SESSION' sudah ada. Attach..."
            tmux attach -t "$SESSION"
            exit 0
        fi

        echo "Membuat tmux session '$SESSION'..."

        # Window 1: webhook receiver
        tmux new-session -d -s "$SESSION" -n "webhook" -c "$SRC_DIR"
        tmux send-keys -t "$SESSION:webhook" \
            "$VENV_PY webhook_receiver.py" C-m

        # Window 2: worker LiveKit
        tmux new-window -t "$SESSION" -n "worker" -c "$SRC_DIR"
        tmux send-keys -t "$SESSION:worker" \
            "$VENV_PY main.py start" C-m

        # Window 3: Redis monitor (semua channel)
        tmux new-window -t "$SESSION" -n "redis" -c "$SRC_DIR"
        tmux send-keys -t "$SESSION:redis" \
            "redis-cli PSUBSCRIBE '*'" C-m

        # Window 4: log JSONL webhook
        tmux new-window -t "$SESSION" -n "log" -c "$SRC_DIR"
        tmux send-keys -t "$SESSION:log" \
            "tail -f resources/data/webhook_incoming/*.jsonl 2>/dev/null || echo 'belum ada file webhook'" C-m

        # Fokus ke window worker
        tmux select-window -t "$SESSION:worker"

        echo "Session '$SESSION' dibuat. Attach..."
        sleep 1
        tmux attach -t "$SESSION"
        ;;

    stop)
        if tmux has-session -t "$SESSION" 2>/dev/null; then
            tmux kill-session -t "$SESSION"
            echo "Session '$SESSION' dihentikan."
        else
            echo "Session '$SESSION' tidak ada."
        fi
        pkill -9 -f "main.py start" 2>/dev/null || true
        pkill -9 -f "webhook_receiver.py" 2>/dev/null || true
        ;;

    status)
        if tmux has-session -t "$SESSION" 2>/dev/null; then
            echo "Session '$SESSION' aktif:"
            tmux list-windows -t "$SESSION"
        else
            echo "Session '$SESSION' tidak ada."
        fi
        echo
        echo "Redis:"
        redis-cli ping 2>/dev/null || echo "  DOWN"
        echo "Webhook:"
        curl -s http://localhost:8082/health 2>/dev/null || echo "  DOWN"
        ;;

    *)
        echo "Pemakaian: $0 {start|stop|status}"
        exit 1
        ;;
esac
