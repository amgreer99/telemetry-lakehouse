# Minor upgrade 26.09.3 -> 26.09.4 with the vendor's package. Its prerm script stops *and disables* the unit and
# postinst does not start it again, so the operator restarts and re-enables it. arc.toml is not a conffile: the
# package replaces it (our settings are in the drop-in, so nothing is lost).
## step: download the package
curl -fsSLO https://github.com/Basekick-Labs/arc/releases/download/v26.09.4/arc_26.09.4_amd64.deb
## step: install it
apt-get install -y -q ./arc_26.09.4_amd64.deb
systemctl is-enabled arc || true   # d5:evidence
systemctl is-active arc || true   # d5:evidence
grep -c d5-marker /etc/arc/arc.toml || true   # d5:evidence
## step: start again and re-enable
systemctl enable --now arc
## ready
curl -sf 127.0.0.1:8100/health >/dev/null
