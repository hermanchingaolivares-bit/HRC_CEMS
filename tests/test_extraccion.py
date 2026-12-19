"""Pruebas de la etapa 3 (src/extraccion.py).

No tocan Google ni el Excel real: usan un libro de Google simulado y un Excel
armado en una carpeta temporal.

    python -m pytest tests/test_extraccion.py -v
"""

import csv
from datetime import date, datetime

import pytest
from openpyxl import Workbook

from src import extraccion
from src.extraccion import nombre_de_archivo


def leer(ruta):
    with ruta.open(encoding="utf-8", newline="") as f:
        return list(csv.reader(f))


# ----------------------------------------------------------------------
# Nombres de archivo: es el contrato con la limpieza
# ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("hoja", "archivo"),
    [
        ("CATASTRO", "CATASTRO"),
        ("PMP IM>12", "PMP_IM_12"),
        ("HDV IM≥12", "HDV_IM_12"),
        ("Datos_Personal Clínico", "Datos_Personal_Clinico"),
        ("EQ. DE BAJA", "EQ_DE_BAJA"),
        ("Revisión_Protocolos", "Revision_Protocolos"),
        ("EQUIPOS CRITICOS 2019", "EQUIPOS_CRITICOS_2019"),
        ("CDT-R23-24", "CDT_R23_24"),
        ("  ", "hoja_sin_nombre"),
    ],
)
def test_nombre_de_archivo(hoja, archivo):
    assert nombre_de_archivo(hoja) == archivo


def test_los_choques_de_nombre_llevan_sufijo():
    nombres = extraccion._nombres_unicos(["PMP IM>12", "PMP IM≥12", "pmp_im_12"])
    assert list(nombres.values()) == ["PMP_IM_12", "PMP_IM_12_2", "pmp_im_12_3"]


# ----------------------------------------------------------------------
# Google Sheet (simulado)
# ----------------------------------------------------------------------


class HojaFalsa:
    def __init__(self, title, valores):
        self.title = title
        self._valores = valores

    def get_all_values(self):
        return self._valores


class LibroFalso:
    def __init__(self, hojas):
        self._hojas = hojas

    def worksheets(self):
        return self._hojas


@pytest.fixture
def sin_pausa(monkeypatch):
    monkeypatch.setattr(extraccion, "PAUSA_ENTRE_HOJAS_S", 0)


def test_google_guarda_cada_hoja_tal_cual(tmp_path, sin_pausa):
    libro = LibroFalso(
        [
            HojaFalsa("Agenda", [["AGENDA AÑO 2026"], ["UNIDAD", "CARGO"], ["UTI", "Jefa (S)"], ["", ""]]),
            HojaFalsa("PMP IM>12", [["SERIE", "FRECUENCIA"], ["0012345", "1/2"]]),
            HojaFalsa("Vacia", []),
        ]
    )
    resumen = extraccion.extraer_google(libro, destino=tmp_path)

    # El titulo de la fila 1 queda: decidir el encabezado es de la limpieza.
    # Filas cortas se rellenan y la fila vacia del final se descarta.
    assert leer(tmp_path / "Agenda.csv") == [
        ["AGENDA AÑO 2026", ""],
        ["UNIDAD", "CARGO"],
        ["UTI", "Jefa (S)"],
    ]
    # El texto llega como texto: ni ceros a la izquierda ni "1/2" se tocan.
    assert leer(tmp_path / "PMP_IM_12.csv")[1] == ["0012345", "1/2"]
    assert (tmp_path / "Vacia.csv").exists()

    conteo = {h.hoja: (h.filas, h.columnas, h.archivo) for h in resumen}
    assert conteo == {
        "Agenda": (3, 2, "Agenda.csv"),
        "PMP IM>12": (2, 2, "PMP_IM_12.csv"),
        "Vacia": (0, 0, "Vacia.csv"),
    }


def test_google_borra_hojas_de_la_corrida_anterior(tmp_path, sin_pausa):
    (tmp_path / "Hoja_que_ya_no_existe.csv").write_text("x", encoding="utf-8")
    (tmp_path / "_resumen_extraccion.csv").write_text("fuente\n", encoding="utf-8")
    extraccion.extraer_google(LibroFalso([HojaFalsa("A", [["1"]])]), destino=tmp_path)
    assert not (tmp_path / "Hoja_que_ya_no_existe.csv").exists()
    assert (tmp_path / "_resumen_extraccion.csv").exists()


# ----------------------------------------------------------------------
# Excel de hojas de vida
# ----------------------------------------------------------------------


@pytest.fixture
def excel(tmp_path):
    libro = Workbook()
    indice = libro.active
    indice.title = "EQUIPOS CRITICOS 2019"
    indice.append(["Titulo"])
    indice.append(["EQUIPO", "NIC", "SERIE"])
    indice.append(["Monitor", 55412, "AB-12"])
    equipo = libro.create_sheet("55412")
    equipo.append(["FECHA", "MP", "MC", "ACTIVIDAD"])
    equipo.append([datetime(2026, 3, 4), "X", None, "Preventivo semestral"])
    equipo.append([date(2026, 5, 6), None, "X", None, 12.5])
    ruta = tmp_path / "HOJAS_DE_VIDA.xlsm"
    libro.save(ruta)
    return ruta


def test_excel_guarda_cada_hoja_con_fechas_iso(excel, tmp_path):
    destino = tmp_path / "raw"
    resumen = extraccion.extraer_excel(excel, destino=destino)

    carpeta = destino / "hojas_de_vida"
    assert leer(carpeta / "EQUIPOS_CRITICOS_2019.csv")[2] == ["Monitor", "55412", "AB-12"]
    assert leer(carpeta / "55412.csv") == [
        ["FECHA", "MP", "MC", "ACTIVIDAD", ""],
        ["2026-03-04", "X", "", "Preventivo semestral", ""],
        ["2026-05-06", "", "X", "", "12.5"],
    ]
    assert [(h.hoja, h.archivo, h.filas) for h in resumen] == [
        ("EQUIPOS CRITICOS 2019", "hojas_de_vida/EQUIPOS_CRITICOS_2019.csv", 3),
        ("55412", "hojas_de_vida/55412.csv", 3),
    ]


def test_excel_inexistente_dice_que_revisar(tmp_path):
    with pytest.raises(FileNotFoundError, match="EXCEL_HOJA_DE_VIDA_PATH"):
        extraccion.extraer_excel(tmp_path / "no_existe.xlsm", destino=tmp_path)


# ----------------------------------------------------------------------
# Resumen
# ----------------------------------------------------------------------


def test_el_resumen_conserva_la_fuente_que_no_se_corrio(tmp_path):
    H = extraccion.HojaExtraida
    extraccion.guardar_resumen([H("google_sheets", "A", "A.csv", 1, 1)], tmp_path)
    extraccion.guardar_resumen([H("excel_hojas_de_vida", "B", "hojas_de_vida/B.csv", 2, 2)], tmp_path)
    extraccion.guardar_resumen([H("google_sheets", "C", "C.csv", 3, 3)], tmp_path)

    filas = leer(tmp_path / "_resumen_extraccion.csv")
    assert filas[0] == ["fuente", "hoja", "archivo", "filas", "columnas", "fecha_extraccion"]
    assert [(f[0], f[1]) for f in filas[1:]] == [("excel_hojas_de_vida", "B"), ("google_sheets", "C")]
