"""live_dd.store_assignment — фиксированное закрепление магазинов за
инстансами Nemotron + валидация (гейт старта).

Задача 2026-12-13 (production-поток live-diarization):
  * 20 магазинов строго за 4 инстансами (по 5 на инстанс);
  * закрепление ФИКСИРОВАННОЕ: файл
    config/live_diarization/store_assignment.yaml — единственный источник
    правды и не меняется после рестарта;
  * магазин НЕ обрабатывается двумя инстансами;
  * при любом нарушении — StoreAssignmentError: обработка НЕ запускается.

Канонический список 20 магазинов — зеркало stats_service/stores.py
(GET :8000/api/stores). При добавлении нового магазина в каталог ОБЯЗАТЕЛЬНО
обновить и файл закрепления, и зеркало CANONICAL_STORES (валидатор
отклонит расхождение).

TEST_STORES — тестовые стенды (одно физическое устройство/состояние
приложения, не магазины): не индексируются и не обрабатываются.
Зеркало stats_service/employee_identity.py::TEST_STORES.
"""
from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from typing import Dict, List, Tuple

import yaml

# Ровно 4 инстанса Nemotron (LIVE_NEMOTRON_ENDPOINTS), 5 магазинов на
# инстанс, 20 всего (зафиксировано в задаче 2026-12-13).
EXPECTED_INSTANCES = 4
EXPECTED_STORES_PER_INSTANCE = 5


class StoreAssignmentError(Exception):
    """Нарушение закрепления магазинов: обработка не должна стартовать."""


# Канонический список 20 магазинов (источник: stats_service/stores.py,
# GET :8000/api/stores). Порядок — канонический (из каталога).
CANONICAL_STORES: Tuple[str, ...] = (
    "г_Армавир_ул_Советской_Армии_177",
    "г_Армавир_ул_Советской_Армии_378",
    "г_Ессентуки_ул_Володарского_27",
    "г_Ессентуки_ул_Октябрьская_294",
    "г_Ессентуки_ул_Первомайская_85",
    "г_Новокубанск_ул_Первомайская",
    "г_Кисловодск_ул_40_лет_Октября_37",
    "г_Кисловодск_ул_Чапаева_71А",
    "г_Лермонтов_пр_Лермонтова_д17",
    "г_Минеральные_Воды_ул_Гагарина_73_А",
    "г_Минеральные_Воды_ул_Московская_д_29_6",
    "г_Пятигорск_Бештаугорское_шоссе_4",
    "г_Пятигорск_ул_Калинина_299",
    "г_Пятигорск_ул_Коллективная_26А",
    "г_Пятигорск_ул_Мира_201а_строение_1",
    "г_Пятигорск_ул_Первомайская_34",
    "г_Ставрополь_ул_50_лет_ВЛКСМ_43_А",
    "г_Ставрополь_ул._Доваторцев_62_А",
    "п_Иноземцево_ул_Гагарина_2Е_(УТЭП)",
    "ст_Ессентукская_ул_Гагарина_5Д",
)

# Тестовые стенды (не магазины): main_store — default STORE_ID клиента
# (windows_client_latest.py), first_store/test_PC/test_store — TEST_STORES
# из stats_service/employee_identity.py. Сессии под этими store_id
# (включая «Подтвердите личность!») НЕ индексируются и НЕ обрабатываются.
TEST_STORES = frozenset({"first_store", "main_store", "test_PC",
                         "test_store"})


@dataclass(frozen=True)
class StoreAssignment:
    """Закрепление магазинов за инстансами (иммутабельное).

    instance_stores[i] — кортеж магазинов инстанса i (== LIVE_NEMOTRON_
    ENDPOINTS[i]); store_to_inst[store] — индекс инстанса магазина.
    """
    path: str
    sha256: str                          # SHA256 файла (воспроизводимость)
    instance_stores: Tuple[Tuple[str, ...], ...]
    store_to_inst: Dict[str, int]

    def inst_of(self, store: str) -> "int | None":
        return self.store_to_inst.get(store)


def load_store_assignment(path: str) -> StoreAssignment:
    """Читает и ВАЛИДИРУЕТ файл закрепления. При любом нарушении —
    StoreAssignmentError (гейт: обработка не запускается)."""
    if not path:
        raise StoreAssignmentError("путь к файлу закрепления не задан")
    if not os.path.isfile(path):
        raise StoreAssignmentError(
            f"не найден файл закрепления магазинов: {path}")
    with open(path, "rb") as f:
        raw = f.read()
    sha = hashlib.sha256(raw).hexdigest()
    try:
        doc = yaml.safe_load(raw.decode("utf-8"))
    except (yaml.YAMLError, UnicodeDecodeError) as e:
        raise StoreAssignmentError(f"YAML-ошибка в {path}: {e}") from e
    if not isinstance(doc, dict) or "instances" not in doc:
        raise StoreAssignmentError(
            f"{path}: отсутствует верхнеуровневый ключ 'instances'")
    insts = doc["instances"]
    if not isinstance(insts, list) or len(insts) != EXPECTED_INSTANCES:
        n = len(insts) if isinstance(insts, list) else "?"
        raise StoreAssignmentError(
            f"{path}: инстансов {n}, требуется {EXPECTED_INSTANCES} "
            f"(== число LIVE_NEMOTRON_ENDPOINTS)")

    seen: Dict[str, int] = {}
    instance_stores: List[Tuple[str, ...]] = []
    for i, inst in enumerate(insts):
        stores = inst.get("stores") if isinstance(inst, dict) else None
        if not isinstance(stores, list):
            raise StoreAssignmentError(
                f"{path}: инстанс {i}: отсутствует список 'stores'")
        clean: List[str] = []
        for st in stores:
            if not isinstance(st, str) or not st.strip():
                raise StoreAssignmentError(
                    f"{path}: инстанс {i}: пустое имя магазина")
            st = st.strip()
            if st in seen:
                raise StoreAssignmentError(
                    f"{path}: магазин задан дважды: {st!r} "
                    f"(инстансы {seen[st]} и {i})")
            seen[st] = i
            clean.append(st)
        if len(clean) != EXPECTED_STORES_PER_INSTANCE:
            raise StoreAssignmentError(
                f"{path}: инстанс {i}: магазинов {len(clean)}, "
                f"требуется {EXPECTED_STORES_PER_INSTANCE}")
        instance_stores.append(tuple(clean))

    missing = [s for s in CANONICAL_STORES if s not in seen]
    extra = [s for s in seen if s not in CANONICAL_STORES]
    if missing or extra:
        raise StoreAssignmentError(
            f"{path}: множество магазинов не совпадает с каноническим "
            f"списком {len(CANONICAL_STORES)}: missing={missing} "
            f"extra={extra}")
    if len(seen) != len(CANONICAL_STORES):
        raise StoreAssignmentError(
            f"{path}: магазинов {len(seen)}, "
            f"требуется {len(CANONICAL_STORES)}")
    return StoreAssignment(path=path, sha256=sha,
                           instance_stores=tuple(instance_stores),
                           store_to_inst=seen)
