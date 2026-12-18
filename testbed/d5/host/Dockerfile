# A "clean host" for demo D5: what a fresh Ubuntu 24.04 cloud VM or a Linux laptop has before anything is installed.
# systemd as PID 1, python3, curl, CA certificates, sudo. Nothing of any stack under test.   SYNTHETIC DATA ONLY.
FROM ubuntu:24.04
ENV container=docker DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends systemd systemd-sysv dbus python3 curl ca-certificates \
      sudo iproute2 procps less tar gzip xz-utils git \
 && rm -f /usr/sbin/policy-rc.d && apt-get clean && rm -rf /var/lib/apt/lists/* \
 && systemctl mask systemd-firstboot.service systemd-udevd.service getty.target console-getty.service \
      systemd-logind.service systemd-resolved.service 2>/dev/null || true
STOPSIGNAL SIGRTMIN+3
CMD ["/sbin/init"]
