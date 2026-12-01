"""Carregamento da configuração e resolução de caminhos do projeto"""

from __future__ import annotations
from pathlib import Path
from typing import Any
import yaml

RAIZ_PROJETO = Path(__file__).resolve().parents[2]


def carregar_configuracao(caminho: Path | None = None) -> dict[str, Any]:
    """Carrega o YAML central do projeto"""
    caminho_configuracao = caminho or RAIZ_PROJETO / "config.yaml"
    with caminho_configuracao.open(encoding="utf-8") as arquivo:
        configuracao = yaml.safe_load(arquivo)
    if not isinstance(configuracao, dict):
        raise ValueError("A configuração deve ser um objeto YAML.")
    return configuracao


def resolver_caminho(caminho_relativo: str) -> Path:
    """Resolve um caminho da configuração em relação à raiz do projeto"""
    return RAIZ_PROJETO / caminho_relativo
