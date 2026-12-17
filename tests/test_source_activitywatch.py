import pytest

from suivi_perso.sources.activitywatch import resolve_base_url, wsl_windows_host_ip

# Extrait réel de /proc/net/route dans WSL2 en mode NAT (passerelle 172.22.160.1)
ROUTE_NAT = """\
Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\t\tMTU\tWindow\tIRTT
eth0\t00000000\t01A016AC\t0003\t0\t0\t0\t00000000\t0\t0\t0
eth0\t00A016AC\t00000000\t0001\t0\t0\t0\t00F0FFFF\t0\t0\t0
"""


def test_passerelle_lue_depuis_proc_net_route(tmp_path):
    f = tmp_path / "route"
    f.write_text(ROUTE_NAT)
    assert wsl_windows_host_ip(f) == "172.22.160.1"


def test_sans_route_par_defaut(tmp_path):
    f = tmp_path / "route"
    f.write_text(ROUTE_NAT.splitlines()[0] + "\n" + ROUTE_NAT.splitlines()[2] + "\n")
    with pytest.raises(RuntimeError):
        wsl_windows_host_ip(f)


def test_url_explicite_inchangee():
    assert resolve_base_url("http://127.0.0.1:5666/") == "http://127.0.0.1:5666"


def test_auto_utilise_la_passerelle(monkeypatch):
    monkeypatch.setattr(
        "suivi_perso.sources.activitywatch.wsl_windows_host_ip", lambda: "172.22.160.1"
    )
    assert resolve_base_url("auto") == "http://172.22.160.1:5600"
