"""Auditoria dos dados brutos"""

from __future__ import annotations

import sys
from pathlib import Path


RAIZ_PROJETO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ_PROJETO / "src"))

from combustiveis.auditoria import executar_auditoria 
from combustiveis.configuracao import carregar_configuracao 


def main() -> int:
    """Executa a auditoria e informa os artefatos criados"""
    configuracao = carregar_configuracao()
    resultado = executar_auditoria(configuracao)
    print(f"Auditoria concluída: {resultado.diretorio.relative_to(RAIZ_PROJETO)}")
    
    for caminho in resultado.arquivos:
        print(f"- {caminho.relative_to(RAIZ_PROJETO)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
