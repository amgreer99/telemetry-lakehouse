# Arc from the vendor's .deb on a clean Ubuntu 24.04 host.   SYNTHETIC DATA ONLY.
## step: download the package
curl -fsSLO https://github.com/Basekick-Labs/arc/releases/download/v26.09.3/arc_26.09.3_amd64.deb
## step: install it
apt-get install -y -q ./arc_26.09.3_amd64.deb
echo '# d5-marker: written at install' >> /etc/arc/arc.toml   # d5:evidence (shows whether an upgrade replaces arc.toml)
## step: settings as a systemd drop-in
install -D -m 644 arc-override.conf /etc/systemd/system/arc.service.d/override.conf
## step: start
systemctl daemon-reload
systemctl enable --now arc
## ready
curl -sf 127.0.0.1:8100/health >/dev/null
