"""
Estructuras de datos para validación

(Usar pydantic o dataclasses si se necesita validación estricta)
"""

from dataclasses import dataclass
from typing import Optional
from datetime import date

# ============= CATÁLOGOS =============

@dataclass
class TipoEquipo:
    """Tipo de equipo médico"""
    nombre: str
    categoria: str  # CRITICO, RELEVANTE, IM_MAYOR_12
    vida_util_anios: Optional[int] = None

@dataclass
class Servicio:
    """Servicio del hospital"""
    nombre: str

@dataclass
class PersonalHRC:
    """Personal de ingeniería clínica"""
    nombre: str
    servicio: str
    cargo: Optional[str] = None
    correo: Optional[str] = None
    anexo: Optional[str] = None

@dataclass
class Proveedor:
    """Empresa proveedora/mantendora"""
    nombre: str
    rut: Optional[str] = None
    direccion: Optional[str] = None

# ============= CENTRAL =============

@dataclass
class Equipo:
    """Equipo médico (tabla central)"""
    serie: str
    tipo_equipo: str
    servicio: str
    marca: Optional[str] = None
    modelo: Optional[str] = None
    fecha_catastro: Optional[date] = None
    responsable: Optional[str] = None
    sector: Optional[str] = None
    n_inventario: Optional[str] = None
    anio_adquisicion: Optional[int] = None

# ============= HISTÓRICAS =============

@dataclass
class PMP:
    """Programa de Mantenimiento Preventivo"""
    pmp: str  # PMP_AÑO_SEMESTRE
    serie: str
    anio: int
    semestre: int
    frecuencia: float
    mes_programado: Optional[int] = None
    ejecutor: Optional[str] = None
    proveedor: Optional[str] = None

@dataclass
class HojaDeVida:
    """Evento en la hoja de vida del equipo"""
    codigo: str
    fecha: date
    evento: str  # ENTREGA, PRESTAMO, ORDEN_TRABAJO, etc
    serie: str
    reporte: Optional[str] = None
    documento: Optional[str] = None
    responsable: Optional[str] = None

@dataclass
class ReporteDeFalla:
    """Fallo reportado en equipo"""
    codigo: str
    fecha: date
    serie: str
    reporte: Optional[str] = None
    documento: Optional[str] = None
    severidad: Optional[int] = None
    ocurrencia: Optional[int] = None
    impacto: Optional[int] = None
    criticidad: Optional[str] = None
    estado: Optional[str] = None
    costo: Optional[float] = None

if __name__ == "__main__":
    print("📋 Modelos de datos definidos")
    print("   - Catálogos (5): TipoEquipo, Servicio, PersonalHRC, Proveedor")
    print("   - Central (1): Equipo")
    print("   - Históricas (3): PMP, HojaDeVida, ReporteDeFalla")
