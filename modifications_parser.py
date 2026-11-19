import csv
import hashlib
import io
import json
import math
import os
import re
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple
from urllib.parse import quote

import requests

from utils import Config, Logger


MOD_CLASS_ORDER = {
    "exp_fighter": ["lth", "armor", "weapon"],
    "exp_bomber": ["lth", "armor", "weapon"],
    "exp_assault": ["lth", "armor", "weapon"],
    "exp_helicopter": ["lth", "armor", "weapon"],
    "exp_tank": ["mobility", "protection", "firepower"],
    "exp_heavy_tank": ["mobility", "protection", "firepower"],
    "exp_tank_destroyer": ["mobility", "protection", "firepower"],
    "exp_SPAA": ["mobility", "protection", "firepower"],
    "exp_destroyer": ["seakeeping", "unsinkability", "firepower"],
    "exp_cruiser": ["seakeeping", "unsinkability", "firepower"],
    "exp_battleship": ["seakeeping", "unsinkability", "firepower"],
    "exp_boat": ["seakeeping", "unsinkability", "firepower"],
    "exp_torpedo_boat": ["seakeeping", "unsinkability", "firepower"],
    "exp_gun_boat": ["seakeeping", "unsinkability", "firepower"],
    "exp_torpedo_gun_boat": ["seakeeping", "unsinkability", "firepower"],
    "exp_submarine_chaser": ["seakeeping", "unsinkability", "firepower"],
    "exp_naval_ferry_barge": ["seakeeping", "unsinkability", "firepower"],
}

AIR_CLASSES = {"exp_fighter", "exp_bomber", "exp_assault", "exp_helicopter"}
GROUND_CLASSES = {"exp_tank", "exp_heavy_tank", "exp_tank_destroyer", "exp_SPAA"}
SEA_CLASSES = {
    "exp_destroyer",
    "exp_cruiser",
    "exp_battleship",
    "exp_boat",
    "exp_torpedo_boat",
    "exp_gun_boat",
    "exp_torpedo_gun_boat",
    "exp_submarine_chaser",
    "exp_naval_ferry_barge",
}

# Порядок важен: клиент выбирает первый подходящий суффикс.
MOD_GENERIC_SUFFIXES = [
    "_turret_new_gun",
    "_new_gun",
    "_turret_belt_pack",
    "_belt_pack",
]

DEFAULT_CDN_BASE = "https://cdn.jsdelivr.net/gh/gszabi99/War-Thunder-Datamine@master/"
DEFAULT_RAW_BASE = "https://raw.githubusercontent.com/gszabi99/War-Thunder-Datamine/master/"
DEFAULT_MODIFICATIONS_URL = (
    "https://cdn.jsdelivr.net/gh/gszabi99/War-Thunder-Datamine@master/"
    "char.vromfs.bin_u/config/modifications.blkx"
)
DEFAULT_MODIFICATIONS_FALLBACKS = (
    "https://raw.githubusercontent.com/gszabi99/War-Thunder-Datamine/master/"
    "char.vromfs.bin_u/config/modifications.blkx"
)
DEFAULT_UNITS_MODIFICATIONS_URL = (
    "https://raw.githubusercontent.com/gszabi99/War-Thunder-Datamine/master/"
    "lang.vromfs.bin_u/lang/units_modifications.csv"
)
DEFAULT_UNITS_MODIFICATIONS_FALLBACKS = (
    "https://cdn.jsdelivr.net/gh/gszabi99/War-Thunder-Datamine@master/"
    "lang.vromfs.bin_u/lang/units_modifications.csv"
)
DEFAULT_UNITS_WEAPONRY_URL = (
    "https://raw.githubusercontent.com/gszabi99/War-Thunder-Datamine/master/"
    "lang.vromfs.bin_u/lang/units_weaponry.csv"
)
DEFAULT_UNITS_WEAPONRY_FALLBACKS = (
    "https://cdn.jsdelivr.net/gh/gszabi99/War-Thunder-Datamine@master/"
    "lang.vromfs.bin_u/lang/units_weaponry.csv"
)
IMAGE_BASE_URL = "https://static.encyclopedia.warthunder.com/gui_skin/"

MODIFICATIONS_CSV_FIELDNAMES = [
    "node_external_id",
    "mod_id",
    "name_ru",
    "name_en",
    "image_url",
    "research_rp",
    "req_mod_id",
    "tier",
    "category",
    "gui_pos_x",
    "gui_pos_y",
]

MODIFICATION_META_CSV_FIELDNAMES = [
    "node_external_id",
    "talisman_cost_ge",
    "need_buy_tier2",
    "need_buy_tier3",
    "need_buy_tier4",
]


def _safe_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    if value is None or value == "":
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _format_caliber(value: Any) -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return str(value)
    if math.isfinite(number) and number.is_integer():
        return str(int(number))
    return f"{number:.2f}".rstrip("0").rstrip(".")


def _is_caliber_cannon(value: Any) -> bool:
    try:
        return float(value) >= 15.0
    except (TypeError, ValueError):
        return False


class ModificationsParser:
    """Парсер модификаций техники для окна модификаций калькулятора."""

    def __init__(self, config_path: str = "config.txt"):
        self.config = Config(config_path)
        self.logger = Logger("modifications_parser", "modifications_parser_debug.log")
        self._thread_local = threading.local()
        self.prefetch_workers = max(
            1,
            _safe_int(self.config.get("modifications_prefetch_workers", 8), 8),
        )

        self.cdn_base = self.config.get("datamine_cdn_base", DEFAULT_CDN_BASE)
        self.raw_base = self.config.get("datamine_raw_base", DEFAULT_RAW_BASE)
        if not self.cdn_base.endswith("/"):
            self.cdn_base += "/"
        if not self.raw_base.endswith("/"):
            self.raw_base += "/"

        cache_dir = self.config.get("modifications_cache_dir", ".cache/modifications")
        self.base_cache_dir = Path(cache_dir)
        self.base_cache_dir.mkdir(parents=True, exist_ok=True)
        self.cache_dir = self.base_cache_dir

        self.wpcost: Dict[str, Dict[str, Any]] = {}
        self.global_mods: Dict[str, Dict[str, Any]] = {}
        self.mod_localization: Dict[str, Dict[str, str]] = {}
        self.weaponry_localization: Dict[str, Dict[str, str]] = {}
        self.shop_vehicles: Dict[str, Dict[str, str]] = {}

        self.unit_cache: Dict[str, Optional[Dict[str, Any]]] = {}
        self.weapon_cache: Dict[str, Optional[Dict[str, Any]]] = {}
        self.unit_blk_path_cache: Dict[str, List[str]] = {}
        self.pack_blk_path_cache: Dict[Tuple[str, str], List[str]] = {}
        self.image_cache: Dict[str, str] = {}
        self.missing_images: Set[str] = set()

        self.name_sources: Counter = Counter()
        self.ammo_name_sources: Counter = Counter()

    # ------------------------------------------------------------------
    # Загрузка источников
    # ------------------------------------------------------------------

    def _get_session(self) -> requests.Session:
        session = getattr(self._thread_local, "session", None)
        if session is None:
            session = requests.Session()
            session.trust_env = False
            session.headers.update({"Accept-Encoding": "identity"})
            self._thread_local.session = session
        return session

    def _urls(self, primary_key: str, fallback_key: str, default_primary: str, default_fallback: str) -> List[str]:
        primary = self.config.get(primary_key, default_primary)
        fallbacks = self.config.get(fallback_key, default_fallback) or ""
        urls = [primary] + [item.strip() for item in str(fallbacks).split(",") if item.strip()]
        result = []
        for url in urls:
            if url and url not in result:
                result.append(url)
        return result

    def _download_text(self, urls: Iterable[str], timeout: int = 45) -> str:
        errors: List[str] = []
        session = self._get_session()
        for url in urls:
            for attempt in range(3):
                try:
                    response = session.get(url, timeout=timeout)
                    if response.status_code in (403, 404):
                        errors.append(f"{url}: HTTP {response.status_code}")
                        break
                    if response.status_code == 429 or response.status_code >= 500:
                        errors.append(f"{url}: HTTP {response.status_code}")
                        if attempt < 2:
                            time.sleep(1.0 + attempt)
                            continue
                        break
                    response.raise_for_status()
                    return response.text
                except requests.RequestException as exc:
                    errors.append(f"{url}: {exc}")
                    if attempt < 2:
                        time.sleep(0.5)
                        continue
                    break
        raise RuntimeError("Не удалось загрузить данные: " + "; ".join(errors[-6:]))

    def _fetch_json_cached(self, urls: Iterable[str], cache_relative: str, timeout: int = 45) -> Dict[str, Any]:
        path = self.cache_dir / cache_relative
        if path.exists():
            try:
                with path.open("r", encoding="utf-8") as handle:
                    return json.load(handle)
            except (OSError, json.JSONDecodeError) as exc:
                self.logger.log(f"Повреждён кэш {path}: {exc}", "warning")

        text = self._download_text(urls, timeout=timeout)
        data = json.loads(text.lstrip("\ufeff"))
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = path.with_name(
            f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        with tmp_path.open("w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False)
        tmp_path.replace(path)
        return data

    def _load_localization(self, urls: Iterable[str]) -> Dict[str, Dict[str, str]]:
        text = self._download_text(urls, timeout=60).lstrip("\ufeff")
        reader = csv.reader(io.StringIO(text), delimiter=";", quotechar='"')
        next(reader, None)
        result: Dict[str, Dict[str, str]] = {}
        for row in reader:
            if len(row) < 7:
                continue
            key = row[0].strip()
            if not key:
                continue
            english = row[1].strip()
            russian = row[6].strip()
            if not russian and english:
                russian = english
            if not english and russian:
                english = russian
            if not english and not russian:
                continue
            item = {"ru": russian, "en": english}
            result[key] = item
            result.setdefault(key.lower(), item)
        return result

    def _load_shop_vehicles(self, shop_csv_path: str) -> Dict[str, Dict[str, str]]:
        try:
            with open(shop_csv_path, "r", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
        except FileNotFoundError:
            raise RuntimeError(
                f"Файл {shop_csv_path} не найден. Сначала выполните основной парсинг shop.blkx"
            )

        result: Dict[str, Dict[str, str]] = {}
        for row in rows:
            unit_id = (row.get("id") or "").strip().lower()
            if not unit_id or (row.get("type") or "").strip() != "vehicle":
                continue
            result[unit_id] = row
        return result

    def _normalize_wpcost(self, raw: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
        result: Dict[str, Dict[str, Any]] = {}
        conflicts = 0
        for unit_id, unit_data in raw.items():
            if not isinstance(unit_data, dict) or "unitClass" not in unit_data:
                continue
            normalized = unit_id.lower()
            if normalized in result:
                conflicts += 1
                continue
            result[normalized] = unit_data
        if conflicts:
            self.logger.log(f"Конфликтов ID после нормализации wpcost: {conflicts}", "warning")
        return result

    def _fetch_datamine_version(self) -> str:
        urls = self._urls(
            "version_url",
            "version_fallback_urls",
            self.raw_base + "version",
            self.cdn_base + "version",
        )
        try:
            raw_version = self._download_text(urls, timeout=20).strip()
            version = re.sub(r"[^0-9A-Za-z._-]+", "_", raw_version)[:64].strip("._-")
            return version or "unknown"
        except Exception as exc:
            self.logger.log(f"Не удалось определить версию datamine: {exc}", "warning")
            return "unknown"

    def load_sources(self, shop_csv_path: str = "shop.csv", preloaded_wpcost: Optional[Dict[str, Any]] = None):
        self.logger.log("Загрузка источников модификаций...")

        # Кэш unit/weapon blkx привязан к версии датамайна, чтобы после
        # обновления игры не использовать устаревшие имена снарядов.
        datamine_version = self._fetch_datamine_version()
        self.cache_dir = self.base_cache_dir / datamine_version
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.logger.log(f"Версия datamine для кэша: {datamine_version}")

        if preloaded_wpcost is None:
            wpcost_urls = self._urls(
                "wpcost_url",
                "wpcost_fallback_urls",
                self.cdn_base + "char.vromfs.bin_u/config/wpcost.blkx",
                self.raw_base + "char.vromfs.bin_u/config/wpcost.blkx",
            )
            raw_wpcost = self._fetch_json_cached(wpcost_urls, "global/wpcost.json", timeout=120)
        else:
            raw_wpcost = preloaded_wpcost
            self.logger.log("Используются предзагруженные данные wpcost.blkx")

        self.wpcost = self._normalize_wpcost(raw_wpcost)

        modifications_urls = self._urls(
            "modifications_url",
            "modifications_fallback_urls",
            DEFAULT_MODIFICATIONS_URL,
            DEFAULT_MODIFICATIONS_FALLBACKS,
        )
        modifications_data = self._fetch_json_cached(
            modifications_urls,
            "global/modifications.json",
            timeout=60,
        )
        self.global_mods = modifications_data.get("modifications", modifications_data)

        self.mod_localization = self._load_localization(
            self._urls(
                "units_modifications_url",
                "units_modifications_fallback_urls",
                DEFAULT_UNITS_MODIFICATIONS_URL,
                DEFAULT_UNITS_MODIFICATIONS_FALLBACKS,
            )
        )
        self.weaponry_localization = self._load_localization(
            self._urls(
                "units_weaponry_url",
                "units_weaponry_fallback_urls",
                DEFAULT_UNITS_WEAPONRY_URL,
                DEFAULT_UNITS_WEAPONRY_FALLBACKS,
            )
        )
        self.shop_vehicles = self._load_shop_vehicles(shop_csv_path)

        self.logger.log(f"Юнитов в shop.csv: {len(self.shop_vehicles)}")
        self.logger.log(f"Юнитов в wpcost: {len(self.wpcost)}")
        self.logger.log(f"Модификаций в modifications.blkx: {len(self.global_mods)}")
        self.logger.log(f"Строк локализации модификаций: {len(self.mod_localization)}")
        self.logger.log(f"Строк локализации вооружения: {len(self.weaponry_localization)}")

    # ------------------------------------------------------------------
    # Правила клиента
    # ------------------------------------------------------------------

    def _global_mod(self, mod_id: str) -> Dict[str, Any]:
        value = self.global_mods.get(mod_id)
        return value if isinstance(value, dict) else {}

    def _mod_class(self, mod_id: str, mod: Dict[str, Any]) -> str:
        return mod.get("modClass") or self._global_mod(mod_id).get("modClass", "") or ""

    def _bullets_group(self, mod_id: str) -> str:
        modification = self.global_mods.get(mod_id)
        if isinstance(modification, dict):
            group = modification.get("group") or ""
            if not group:
                return ""
            effects = modification.get("effects")
            if isinstance(effects, dict):
                for effect_name in effects:
                    if effect_name == "additiveBulletMod":
                        underscore_idx = group.find("_")
                        if underscore_idx > 0:
                            return group[:underscore_idx]
                    if effect_name in ("bulletMod", "additiveBulletMod"):
                        return group
            return ""
        if mod_id.endswith("_default"):
            return mod_id[:-8]
        return ""

    def _is_in_tree(self, mod_id: str, mod: Dict[str, Any], unit_class: str) -> bool:
        global_mod = self._global_mod(mod_id)
        if mod.get("isHidden", global_mod.get("isHidden", False)):
            return False

        cost_gold = mod.get("costGold")
        if cost_gold is None:
            cost_gold = global_mod.get("costGold", 0)
        if cost_gold:
            return False

        if self._bullets_group(mod_id):
            return False

        order = MOD_CLASS_ORDER.get(unit_class)
        if order is None:
            raise ValueError(f"Неизвестный unitClass: {unit_class}")
        return self._mod_class(mod_id, mod) in order

    def _is_free_unit(self, modifications: List[Tuple[str, Dict[str, Any]]]) -> bool:
        if not modifications:
            return False
        for _, mod in modifications:
            if mod.get("reqExp") not in (0, None):
                return False
            if mod.get("value") not in (0, None):
                return False
            if mod.get("costGold") not in (0, None):
                return False
            if mod.get("openCostGold") not in (0, None):
                return False
        return True

    # ------------------------------------------------------------------
    # Дерево и координаты (порт modsTree.generateTree/generatePositions)
    # ------------------------------------------------------------------

    def _build_tree(
        self,
        unit: Dict[str, Any],
        unit_class: str,
        normal_mods: Dict[str, Dict[str, Any]],
    ) -> List[Any]:
        order = MOD_CLASS_ORDER[unit_class]
        tree: List[Any] = [None] + [[category] for category in order]

        def parent_of(mod: Dict[str, Any]) -> Optional[str]:
            required = mod.get("reqModification")
            if required:
                if isinstance(required, list):
                    return required[0] if required else None
                return str(required)
            previous = mod.get("prevModification")
            return str(previous) if previous else None

        def find_path(branch: List[Any], name: str) -> Optional[List[int]]:
            for index, item in enumerate(branch):
                if isinstance(item, dict):
                    if item.get("name") == name:
                        return [index]
                elif isinstance(item, list):
                    path = find_path(item, name)
                    if path is not None:
                        return [index] + path
            return None

        def insert(name: str, mod: Dict[str, Any]) -> bool:
            parent = parent_of(mod)
            if not parent:
                category = self._mod_class(name, mod)
                for branch in tree:
                    if isinstance(branch, list) and branch and branch[0] == category:
                        branch.append({"name": name, **mod})
                        return True
                return False

            path = find_path(tree, parent)
            if path is None:
                return False

            branch = tree
            for index in path[:-1]:
                branch = branch[index]
            last_index = path[-1]
            if last_index == 0:
                branch.append({"name": name, **mod})
            else:
                branch[last_index] = [branch[last_index], {"name": name, **mod}]
            return True

        pending: List[str] = []
        for name, mod in normal_mods.items():
            if not insert(name, mod):
                pending.append(name)

        changed = True
        while pending and changed:
            changed = False
            for name in list(reversed(pending)):
                if insert(name, normal_mods[name]):
                    pending.remove(name)
                    changed = True

        if pending:
            raise ValueError(
                f"Не удалось разместить модификации юнита {unit.get('name', '?')}: {pending}"
            )

        return [
            branch
            for branch in tree
            if not (
                isinstance(branch, list)
                and branch
                and isinstance(branch[0], str)
                and len(branch) == 1
            )
        ]

    @staticmethod
    def _shift_x(branch: Any, offset: int):
        if isinstance(branch, dict):
            branch["x"] = branch.get("x", 0) + offset
        elif isinstance(branch, list):
            for item in branch:
                ModificationsParser._shift_x(item, offset)

    @staticmethod
    def _merge_offset(branch: Any, tiers: Dict[int, int]) -> int:
        if isinstance(branch, dict):
            return tiers.get(branch.get("tier"), 0) - branch.get("x", 0)
        if isinstance(branch, list):
            result = 0
            for index, item in enumerate(branch):
                offset = ModificationsParser._merge_offset(item, tiers)
                if index == 0 or result < offset:
                    result = offset
            return result
        return 0

    @staticmethod
    def _add_tiers(base: Dict[int, int], add: Dict[int, int], offset: int) -> Dict[int, int]:
        for tier, width in add.items():
            base[tier] = offset + width
        return base

    def _layout(self, branch: List[Any]) -> Dict[int, int]:
        is_root = branch[0] is None or isinstance(branch[0], str)
        is_category = branch[0] is not None and isinstance(branch[0], str)
        root_tier = -1 if is_root else branch[0].get("tier", 1)
        sides: List[Any] = []
        side_tiers: List[Dict[int, int]] = []
        tiers: Dict[int, int] = {}

        for item in branch[1:]:
            if isinstance(item, dict):
                item["x"] = 0
                item["y"] = item.get("tier", 1) - 1
                item_tiers = {item.get("tier", 1): 1}
                if root_tier >= 0:
                    for tier in range(root_tier + 1, item.get("tier", 1)):
                        item_tiers[tier] = 1
                is_side = is_root or is_category or item.get("tier", 1) == root_tier
            elif isinstance(item, list):
                item_tiers = self._layout(item)
                if item and isinstance(item[0], dict):
                    is_side = item[0].get("tier", 1) == root_tier
                    if root_tier >= 0:
                        for tier in range(root_tier + 1, item[0].get("tier", 1)):
                            item_tiers[tier] = 1
                else:
                    is_side = True
            else:
                continue

            if is_side:
                sides.append(item)
                side_tiers.append(item_tiers)
            else:
                offset = self._merge_offset(item, tiers) if tiers else 0
                if offset:
                    self._shift_x(item, offset)
                self._add_tiers(tiers, item_tiers, offset)

        if not is_root:
            tier = branch[0].get("tier", 1)
            tiers[tier] = 1
            branch[0]["x"] = 0
            branch[0]["y"] = tier - 1
            if sides:
                have_left = len(sides) > 1
                last_right = len(sides) - 1 if have_left else len(sides)
                for index in range(last_right):
                    offset = self._merge_offset(sides[index], tiers)
                    self._shift_x(sides[index], offset)
                    self._add_tiers(tiers, side_tiers[index], offset)
                if have_left:
                    index = len(sides) - 1
                    offset = max(side_tiers[index].values(), default=1)
                    self._shift_x(branch, offset)
                    self._shift_x(sides[index], -offset)
                    tiers = self._add_tiers(side_tiers[index], tiers, offset)
        elif is_category:
            for free_mod in sides:
                free_mod["x"] = tiers.get(free_mod.get("tier", 1), 0)
                tiers[free_mod.get("tier", 1)] = free_mod["x"] + 1
        else:
            width = 0
            for item, item_tiers in zip(sides, side_tiers):
                if width > 0:
                    self._shift_x(item, width)
                width += max(1, max(item_tiers.values(), default=1))

        return tiers

    def _collect_tree_mods(
        self,
        branch: Any,
        category: Optional[str] = None,
        result: Optional[List[Tuple[Optional[str], Dict[str, Any]]]] = None,
    ) -> List[Tuple[Optional[str], Dict[str, Any]]]:
        if result is None:
            result = []
        if isinstance(branch, list):
            if branch and isinstance(branch[0], str):
                child_category = branch[0]
                for item in branch[1:]:
                    self._collect_tree_mods(item, child_category, result)
            else:
                for item in branch:
                    self._collect_tree_mods(item, category, result)
        elif isinstance(branch, dict):
            result.append((category, branch))
        return result

    # ------------------------------------------------------------------
    # Имена
    # ------------------------------------------------------------------

    def _loc_get(self, mapping: Dict[str, Dict[str, str]], key: str) -> Optional[Dict[str, str]]:
        value = mapping.get(key)
        if value is None:
            value = mapping.get(key.lower())
        return value

    def _resolve_generic_name(self, mod_id: str, mod: Dict[str, Any]) -> Optional[Tuple[str, str]]:
        for suffix in MOD_GENERIC_SUFFIXES:
            if not mod_id.endswith(suffix):
                continue
            localization = self._loc_get(self.mod_localization, f"modification/{suffix}")
            if not localization:
                return None
            caliber = mod.get("caliber")
            if caliber is None:
                caliber = self._global_mod(mod_id).get("caliber")
            if caliber in (None, 0, 0.0):
                return None
            if _is_caliber_cannon(caliber):
                cannon = self._loc_get(self.mod_localization, f"modification/{suffix}/cannon")
                if cannon:
                    localization = cannon
            value = _format_caliber(caliber)
            return (
                localization["ru"].replace("%s", value),
                localization["en"].replace("%s", value),
            )
        return None

    def _lookup_bullet_name(self, bullet_name: str) -> Optional[Tuple[str, str]]:
        for key in (
            bullet_name,
            f"{bullet_name}/name/short",
            f"{bullet_name}/name",
            f"weapons/{bullet_name}/short",
            f"weapons/{bullet_name}/name/short",
            f"weapons/{bullet_name}/name",
            f"weapons/{bullet_name}",
        ):
            localization = self._loc_get(self.weaponry_localization, key)
            if localization:
                return localization["ru"], localization["en"]
        return None

    @staticmethod
    def _bullet_name_from_block(block: Any) -> Optional[str]:
        if not isinstance(block, dict):
            return None
        bullet = block.get("bullet")
        if isinstance(bullet, dict):
            value = bullet.get("bulletName")
            return str(value) if value else None
        if isinstance(bullet, list):
            for item in bullet:
                if isinstance(item, dict):
                    value = item.get("bulletName")
                    if value:
                        return str(value)
        return None

    @staticmethod
    def _payload_name_from_weapon(weapon_data: Any) -> Optional[str]:
        if not isinstance(weapon_data, dict):
            return None
        for key in ("bomb", "rocket", "payload"):
            payload = weapon_data.get(key)
            if isinstance(payload, dict):
                value = payload.get("bulletName")
                if value:
                    return str(value)
            elif isinstance(payload, list):
                for item in payload:
                    if isinstance(item, dict):
                        value = item.get("bulletName")
                        if value:
                            return str(value)
        return None

    def _resolve_ammo_pack_name(
        self,
        unit_id: str,
        pack_id: str,
        unit_mods: Dict[str, Dict[str, Any]],
        unit_class: str,
    ) -> Optional[Tuple[str, str]]:
        child_mods: List[str] = []
        for mod_id, mod in unit_mods.items():
            if not isinstance(mod, dict):
                continue
            required = mod.get("reqModification")
            if isinstance(required, list):
                required_list = required
            elif required:
                required_list = [required]
            else:
                required_list = []
            if pack_id not in required_list:
                continue
            effects = self._global_mod(mod_id).get("effects")
            if isinstance(effects, dict) and (
                "additiveBulletMod" in effects or "bulletMod" in effects
            ):
                child_mods.append(mod_id)

        if not child_mods:
            self.ammo_name_sources["no_children"] += 1
            return None

        unit_data = self._get_unit_data(unit_id, unit_class)
        if not unit_data:
            self.ammo_name_sources["no_unit_file"] += 1
            return None

        all_paths = self.unit_blk_path_cache.get(unit_id)
        if all_paths is None:
            all_paths = self._collect_blk_paths(unit_data)
            self.unit_blk_path_cache[unit_id] = all_paths
        direct_paths = [path for path in all_paths if "weaponpresets" not in path.lower()]
        preset_paths = [path for path in all_paths if "weaponpresets" in path.lower()]

        for child_id in child_mods:
            # В weapon blkx блок часто назван по effects.additiveBulletMod,
            # а не по ID модификации (например, 76mm_AP_1942 ->
            # 76mm_ussr_AP_1942). Пробуем оба варианта.
            effects = self._global_mod(child_id).get("effects")
            block_ids: List[str] = []
            if isinstance(effects, dict):
                for key in ("additiveBulletMod", "bulletMod"):
                    value = effects.get(key)
                    if isinstance(value, str) and value:
                        block_ids.append(value)
            block_ids.append(child_id)
            block_ids = list(dict.fromkeys(block_ids))

            for path in direct_paths:
                weapon_data = self._get_weapon_data(path)
                if not weapon_data:
                    continue
                for block_id in block_ids:
                    bullet_name = self._bullet_name_from_block(weapon_data.get(block_id))
                    if bullet_name:
                        localized = self._lookup_bullet_name(bullet_name)
                        if localized:
                            self.ammo_name_sources["child_bullet"] += 1
                            return localized

        # Для бомб/ракет block с именем модификации может отсутствовать:
        # ищем файл, привязанный к пакету через reqModification.
        pack_cache_key = (unit_id, pack_id)
        pack_paths = self.pack_blk_path_cache.get(pack_cache_key)
        if pack_paths is None:
            pack_paths = self._collect_pack_blk_paths(unit_data, pack_id)
            self.pack_blk_path_cache[pack_cache_key] = pack_paths
        for path in pack_paths:
            weapon_data = self._get_weapon_data(path)
            if not weapon_data:
                continue
            bullet_name = self._payload_name_from_weapon(weapon_data)
            if bullet_name:
                localized = self._lookup_bullet_name(bullet_name)
                if localized:
                    self.ammo_name_sources["pack_payload"] += 1
                    return localized

        # Последняя попытка: пресеты и их вложенные blk.
        for path in preset_paths:
            preset_data = self._get_weapon_data(path)
            if not preset_data:
                continue
            for nested_path in self._collect_blk_paths(preset_data):
                weapon_data = self._get_weapon_data(nested_path)
                if not weapon_data:
                    continue
                for child_id in child_mods:
                    effects = self._global_mod(child_id).get("effects")
                    block_ids = []
                    if isinstance(effects, dict):
                        for key in ("additiveBulletMod", "bulletMod"):
                            value = effects.get(key)
                            if isinstance(value, str) and value:
                                block_ids.append(value)
                    block_ids.append(child_id)
                    block_ids = list(dict.fromkeys(block_ids))
                    for block_id in block_ids:
                        bullet_name = self._bullet_name_from_block(
                            weapon_data.get(block_id)
                        )
                        if bullet_name:
                            localized = self._lookup_bullet_name(bullet_name)
                            if localized:
                                self.ammo_name_sources["preset_bullet"] += 1
                                return localized

        if len(child_mods) == 1:
            for path in direct_paths:
                weapon_data = self._get_weapon_data(path)
                if not weapon_data:
                    continue
                bullet_name = self._payload_name_from_weapon(weapon_data)
                if bullet_name:
                    localized = self._lookup_bullet_name(bullet_name)
                    if localized:
                        self.ammo_name_sources["single_payload"] += 1
                        return localized

        self.ammo_name_sources["not_found"] += 1
        return None

    def _resolve_name(
        self,
        unit_id: str,
        mod_id: str,
        mod: Dict[str, Any],
        unit_mods: Dict[str, Dict[str, Any]],
        unit_class: str,
    ) -> Tuple[str, str]:
        direct = self._loc_get(self.mod_localization, f"modification/{mod_id}")
        if direct:
            self.name_sources["direct"] += 1
            return direct["ru"], direct["en"]

        if mod_id.endswith("_ammo_pack"):
            ammo = self._resolve_ammo_pack_name(unit_id, mod_id, unit_mods, unit_class)
            if ammo:
                self.name_sources["ammo_pack"] += 1
                return ammo
            self.name_sources["ammo_pack_raw"] += 1
        else:
            generic = self._resolve_generic_name(mod_id, mod)
            if generic:
                self.name_sources["generic"] += 1
                return generic

        short = self._loc_get(self.mod_localization, f"modification/{mod_id}/short")
        if short:
            self.name_sources["short"] += 1
            return short["ru"], short["en"]

        self.name_sources["raw"] += 1
        return mod_id, mod_id

    # ------------------------------------------------------------------
    # Unit/weapon blkx и изображения
    # ------------------------------------------------------------------

    def _unit_path_candidates(self, unit_id: str, unit_class: str) -> List[str]:
        air = f"aces.vromfs.bin_u/gamedata/flightmodels/{unit_id}.blkx"
        ground = f"aces.vromfs.bin_u/gamedata/units/tankmodels/{unit_id}.blkx"
        sea = f"aces.vromfs.bin_u/gamedata/units/ships/{unit_id}.blkx"

        if unit_class in AIR_CLASSES:
            candidates = [air, ground, sea]
        elif unit_class in GROUND_CLASSES:
            candidates = [ground, air, sea]
        elif unit_class in SEA_CLASSES:
            candidates = [sea, ground, air]
        else:
            candidates = [air, ground, sea]
        return candidates

    def _get_unit_data(self, unit_id: str, unit_class: str) -> Optional[Dict[str, Any]]:
        if unit_id in self.unit_cache:
            return self.unit_cache[unit_id]

        cache_relative = f"units/{unit_id}.json"
        cache_path = self.cache_dir / cache_relative
        if cache_path.exists():
            try:
                with cache_path.open("r", encoding="utf-8") as handle:
                    data = json.load(handle)
                self.unit_cache[unit_id] = data
                return data
            except (OSError, json.JSONDecodeError):
                pass

        last_error: Optional[Exception] = None
        for path in self._unit_path_candidates(unit_id, unit_class):
            try:
                data = self._fetch_json_cached(
                    [self.cdn_base + path, self.raw_base + path],
                    cache_relative,
                    timeout=30,
                )
                self.unit_cache[unit_id] = data
                return data
            except Exception as exc:
                last_error = exc

        self.logger.log(f"Не найден unit blkx для {unit_id}: {last_error}", "debug")
        self.unit_cache[unit_id] = None
        return None

    def _normalize_blk_path(self, path: str) -> List[str]:
        normalized = path.strip().replace("\\", "/")
        if normalized.startswith("/"):
            normalized = normalized[1:]
        if not normalized.startswith("aces.vromfs.bin_u/"):
            normalized = "aces.vromfs.bin_u/" + normalized
        if normalized.lower().endswith(".blk"):
            normalized = normalized[:-4] + ".blkx"
        elif not normalized.lower().endswith(".blkx"):
            normalized += ".blkx"

        candidates = [normalized.lower(), normalized]
        return list(dict.fromkeys(candidates))

    def _get_weapon_data(self, path: str) -> Optional[Dict[str, Any]]:
        candidates = self._normalize_blk_path(path)
        cache_key = candidates[0]
        if cache_key in self.weapon_cache:
            return self.weapon_cache[cache_key]

        digest = hashlib.sha1(cache_key.encode("utf-8")).hexdigest()
        cache_relative = f"weapons/{digest}.json"
        cache_path = self.cache_dir / cache_relative
        if cache_path.exists():
            try:
                with cache_path.open("r", encoding="utf-8") as handle:
                    data = json.load(handle)
                self.weapon_cache[cache_key] = data
                return data
            except (OSError, json.JSONDecodeError):
                pass

        for candidate in candidates:
            try:
                data = self._fetch_json_cached(
                    [self.cdn_base + candidate, self.raw_base + candidate],
                    cache_relative,
                    timeout=30,
                )
                self.weapon_cache[cache_key] = data
                return data
            except Exception:
                continue

        self.weapon_cache[cache_key] = None
        return None

    def _collect_blk_paths(self, value: Any, result: Optional[List[str]] = None) -> List[str]:
        if result is None:
            result = []
        if isinstance(value, dict):
            for key, item in value.items():
                if key == "blk" and isinstance(item, str) and "gamedata/" in item:
                    result.append(item)
                else:
                    self._collect_blk_paths(item, result)
        elif isinstance(value, list):
            for item in value:
                self._collect_blk_paths(item, result)
        return list(dict.fromkeys(result))

    def _collect_pack_blk_paths(
        self,
        value: Any,
        pack_id: str,
        result: Optional[List[str]] = None,
    ) -> List[str]:
        if result is None:
            result = []
        if isinstance(value, dict):
            required = value.get("reqModification")
            if isinstance(required, list):
                required_list = required
            elif required:
                required_list = [required]
            else:
                required_list = []
            if pack_id in required_list:
                self._collect_blk_paths(value, result)
            for item in value.values():
                self._collect_pack_blk_paths(item, pack_id, result)
        elif isinstance(value, list):
            for item in value:
                self._collect_pack_blk_paths(item, pack_id, result)
        return list(dict.fromkeys(result))

    def _units_needing_ammo_resolution(self) -> List[Tuple[str, str]]:
        result: List[Tuple[str, str]] = []
        for unit_id in sorted(self.shop_vehicles):
            unit = self.wpcost.get(unit_id)
            if not isinstance(unit, dict):
                continue
            unit_class = unit.get("unitClass")
            if not unit_class or unit_class == "exp_human":
                continue
            if unit_class not in MOD_CLASS_ORDER:
                continue

            unit_mods = unit.get("modifications") or {}
            normal_mods = {
                mod_id: mod
                for mod_id, mod in unit_mods.items()
                if isinstance(mod, dict) and self._is_in_tree(mod_id, mod, unit_class)
            }
            if not normal_mods or self._is_free_unit(list(normal_mods.items())):
                continue

            for mod_id in normal_mods:
                if not mod_id.endswith("_ammo_pack"):
                    continue
                if self._loc_get(self.mod_localization, f"modification/{mod_id}"):
                    continue
                result.append((unit_id, unit_class))
                break
        return result

    def _prefetch_unit_files(self, tasks: List[Tuple[str, str]]):
        if not tasks:
            return
        self.logger.log(
            f"Предзагрузка unit blkx: {len(tasks)} файлов, потоков: {self.prefetch_workers}"
        )
        completed = 0
        with ThreadPoolExecutor(max_workers=self.prefetch_workers) as executor:
            futures = {
                executor.submit(self._get_unit_data, unit_id, unit_class): unit_id
                for unit_id, unit_class in tasks
            }
            for future in as_completed(futures):
                completed += 1
                try:
                    future.result()
                except Exception as exc:
                    self.logger.log(
                        f"Ошибка предзагрузки unit blkx {futures[future]}: {exc}",
                        "debug",
                    )
                if completed % 100 == 0:
                    self.logger.log(
                        f"Предзагружено unit blkx: {completed}/{len(tasks)}"
                    )

    def _prefetch_weapon_files(self, unit_tasks: List[Tuple[str, str]]):
        paths: Set[str] = set()
        for unit_id, _ in unit_tasks:
            unit_data = self.unit_cache.get(unit_id)
            if not unit_data:
                continue
            paths.update(
                path
                for path in self._collect_blk_paths(unit_data)
                if "weaponpresets" not in path.lower()
            )
        if not paths:
            return

        self.logger.log(
            f"Предзагрузка weapon blkx: {len(paths)} файлов, "
            f"потоков: {self.prefetch_workers}"
        )
        completed = 0
        with ThreadPoolExecutor(max_workers=self.prefetch_workers) as executor:
            futures = {
                executor.submit(self._get_weapon_data, path): path for path in paths
            }
            for future in as_completed(futures):
                completed += 1
                try:
                    future.result()
                except Exception as exc:
                    self.logger.log(
                        f"Ошибка предзагрузки weapon blkx {futures[future]}: {exc}",
                        "debug",
                    )
                if completed % 250 == 0:
                    self.logger.log(
                        f"Предзагружено weapon blkx: {completed}/{len(paths)}"
                    )

    def _extract_image_base(self, image: Any) -> str:
        if not isinstance(image, str) or not image.strip():
            return ""
        base = image.rsplit("#", 1)[-1].strip()
        for extension in (".avif", ".png", ".svg", ".webp"):
            if base.lower().endswith(extension):
                base = base[: -len(extension)]
                break
        return base

    def _resolve_image_url(self, image: Any) -> str:
        base = self._extract_image_base(image)
        if not base:
            self.missing_images.add("")
            return ""

        if base in self.image_cache:
            return self.image_cache[base]

        # В atlases/gameuiskin имена обычно в нижнем регистре, а в данных
        # встречается camelCase (например, shipSupportPlane).
        variants = list(dict.fromkeys((base, base.lower())))
        for variant in variants:
            encoded = quote(variant, safe="")
            for extension in ("png", "svg"):
                url = f"{IMAGE_BASE_URL}{encoded}.{extension}"
                try:
                    response = self._get_session().head(
                        url, timeout=15, allow_redirects=True
                    )
                    if response.status_code == 200:
                        self.image_cache[base] = url
                        return url
                except requests.RequestException:
                    continue

        encoded = quote(base.lower(), safe="")
        url = f"{IMAGE_BASE_URL}{encoded}.png"
        self.image_cache[base] = url
        self.missing_images.add(base)
        self.logger.log(f"Изображение модификации не найдено: {image} -> {url}", "warning")
        return url

    # ------------------------------------------------------------------
    # Основной проход
    # ------------------------------------------------------------------

    def _parse_vehicle(
        self,
        unit_id: str,
        shop_row: Dict[str, str],
    ) -> Tuple[List[Dict[str, Any]], Optional[Dict[str, Any]], str]:
        unit = self.wpcost.get(unit_id)
        if not isinstance(unit, dict):
            return [], None, "missing_wpcost"

        unit_class = unit.get("unitClass")
        if not unit_class:
            raise ValueError(f"У юнита {unit_id} отсутствует unitClass")
        if unit_class == "exp_human":
            return [], None, "human"
        if unit_class not in MOD_CLASS_ORDER:
            raise ValueError(f"Неизвестный unitClass '{unit_class}' у юнита {unit_id}")

        unit_mods = unit.get("modifications") or {}
        if not isinstance(unit_mods, dict):
            unit_mods = {}

        normal_mods: Dict[str, Dict[str, Any]] = {}
        for mod_id, mod in unit_mods.items():
            if not isinstance(mod, dict):
                continue
            if self._is_in_tree(mod_id, mod, unit_class):
                normal_mods[mod_id] = mod

        if not normal_mods:
            return [], None, "no_mods"

        if self._is_free_unit(list(normal_mods.items())):
            return [], None, "free"

        tree = self._build_tree(unit, unit_class, normal_mods)
        self._layout(tree)
        tree_mods = self._collect_tree_mods(tree)
        if not tree_mods:
            return [], None, "no_tree_mods"

        rows: List[Dict[str, Any]] = []
        for category, mod in tree_mods:
            mod_id = mod.get("name")
            if not mod_id:
                continue

            name_ru, name_en = self._resolve_name(
                unit_id,
                mod_id,
                mod,
                unit_mods,
                unit_class,
            )

            required = mod.get("reqModification")
            if isinstance(required, list):
                required = required[0] if required else None
            req_mod_id = str(required) if required else ""

            tier_raw = mod.get("tier")
            if tier_raw is None:
                tier_raw = self._global_mod(mod_id).get("tier")
            tier = _safe_int(tier_raw, 1)

            research_rp = _safe_int(mod.get("reqExp"), 0)
            if research_rp < 0:
                research_rp = 0

            image = mod.get("image")
            if not image:
                image = self._global_mod(mod_id).get("image")
            image_url = self._resolve_image_url(image)

            rows.append(
                {
                    "node_external_id": unit_id,
                    "mod_id": mod_id,
                    "name_ru": name_ru,
                    "name_en": name_en,
                    "image_url": image_url,
                    "research_rp": research_rp,
                    "req_mod_id": req_mod_id,
                    "tier": tier,
                    "category": category or self._mod_class(mod_id, mod),
                    "gui_pos_x": _safe_int(mod.get("x"), 0),
                    "gui_pos_y": _safe_int(mod.get("y"), 0),
                }
            )

        talisman_mod = unit_mods.get("premExpMul")
        talisman_cost = 0
        if isinstance(talisman_mod, dict):
            talisman_cost = _safe_int(talisman_mod.get("costGold"), 0)
        if talisman_cost < 0:
            talisman_cost = 0

        meta = {
            "node_external_id": unit_id,
            "talisman_cost_ge": talisman_cost,
            "need_buy_tier2": max(0, _safe_int(unit.get("needBuyToOpenNextInTier1"), 0)),
            "need_buy_tier3": max(0, _safe_int(unit.get("needBuyToOpenNextInTier2"), 0)),
            "need_buy_tier4": max(0, _safe_int(unit.get("needBuyToOpenNextInTier3"), 0)),
        }

        return rows, meta, "ok"

    def _validate(
        self,
        rows: List[Dict[str, Any]],
        meta_rows: List[Dict[str, Any]],
        strict: bool,
    ) -> List[str]:
        errors: List[str] = []
        by_node: Dict[str, Dict[str, Dict[str, Any]]] = {}
        for row in rows:
            by_node.setdefault(row["node_external_id"], {})[row["mod_id"]] = row

        for row in rows:
            node_id = row["node_external_id"]
            mod_id = row["mod_id"]
            if not row["name_ru"] or not row["name_en"]:
                errors.append(f"{node_id}/{mod_id}: пустое имя")
            if not row["image_url"]:
                errors.append(f"{node_id}/{mod_id}: пустой image_url")
            if not 0 <= row["tier"] <= 4:
                errors.append(f"{node_id}/{mod_id}: tier={row['tier']} вне диапазона 0..4")
            if row["gui_pos_x"] < 0 or row["gui_pos_y"] < -1:
                errors.append(
                    f"{node_id}/{mod_id}: некорректные координаты "
                    f"({row['gui_pos_x']}, {row['gui_pos_y']})"
                )
            req_mod_id = row["req_mod_id"]
            if req_mod_id and req_mod_id not in by_node.get(node_id, {}):
                errors.append(f"{node_id}/{mod_id}: req_mod_id '{req_mod_id}' отсутствует в дереве")

        for meta in meta_rows:
            node_id = meta["node_external_id"]
            for field in ("talisman_cost_ge", "need_buy_tier2", "need_buy_tier3", "need_buy_tier4"):
                if meta[field] < 0:
                    errors.append(f"{node_id}: {field} < 0")

        if self.missing_images:
            missing = sorted(item for item in self.missing_images if item)
            errors.append("Не найдены изображения: " + ", ".join(missing[:20]))

        if errors and strict:
            raise ValueError(
                "Валидация модификаций не пройдена:\n  - " + "\n  - ".join(errors[:50])
            )
        for error in errors:
            self.logger.log(error, "warning")
        return errors

    def _save_csv(self, rows: List[Dict[str, Any]], filename: str, fieldnames: List[str]):
        with open(filename, "w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            for row in rows:
                writer.writerow(row)
        self.logger.log(f"Сохранено {len(rows)} записей в {filename}")

    def run(
        self,
        shop_csv_path: str = "shop.csv",
        output_file: str = "vehicle_modifications.csv",
        meta_output_file: str = "vehicle_modification_meta.csv",
        preloaded_raw: Optional[Dict[str, Any]] = None,
    ) -> bool:
        try:
            self.logger.log("Запуск парсера модификаций...")
            self.load_sources(shop_csv_path=shop_csv_path, preloaded_wpcost=preloaded_raw)

            ammo_tasks = self._units_needing_ammo_resolution()
            self._prefetch_unit_files(ammo_tasks)
            self._prefetch_weapon_files(ammo_tasks)

            rows: List[Dict[str, Any]] = []
            meta_rows: List[Dict[str, Any]] = []
            statuses: Counter = Counter()

            total_units = len(self.shop_vehicles)
            for index, unit_id in enumerate(sorted(self.shop_vehicles), start=1):
                shop_row = self.shop_vehicles[unit_id]
                vehicle_rows, meta, status = self._parse_vehicle(unit_id, shop_row)
                statuses[status] += 1
                if status != "ok":
                    if index % 100 == 0:
                        self.logger.log(f"Обработано юнитов: {index}/{total_units}")
                    continue
                rows.extend(vehicle_rows)
                if meta:
                    meta_rows.append(meta)
                if index % 100 == 0:
                    self.logger.log(f"Обработано юнитов: {index}/{total_units}")

            rows.sort(
                key=lambda row: (
                    row["node_external_id"],
                    row["gui_pos_y"],
                    row["gui_pos_x"],
                    row["mod_id"],
                )
            )
            meta_rows.sort(key=lambda row: row["node_external_id"])

            strict = str(self.config.get("strict_modification_validation", "true")).lower() not in (
                "0",
                "false",
                "no",
            )
            errors = self._validate(rows, meta_rows, strict=strict)

            self._save_csv(rows, output_file, MODIFICATIONS_CSV_FIELDNAMES)
            self._save_csv(meta_rows, meta_output_file, MODIFICATION_META_CSV_FIELDNAMES)

            req_links = sum(1 for row in rows if row["req_mod_id"])
            self.logger.log("Статистика парсера модификаций:")
            self.logger.log(f"  Юнитов в shop.csv: {len(self.shop_vehicles)}")
            self.logger.log(f"  Юнитов с модификациями (ok): {statuses['ok']}")
            self.logger.log(f"  Пропущено free: {statuses['free']}")
            self.logger.log(f"  Пропущено без in-tree модов: {statuses['no_mods']}")
            self.logger.log(f"  Пропущено exp_human: {statuses['human']}")
            self.logger.log(f"  Пропущено без wpcost: {statuses['missing_wpcost']}")
            self.logger.log(f"  Строк модификаций: {len(rows)}")
            self.logger.log(f"  Строк meta: {len(meta_rows)}")
            self.logger.log(f"  req-связей: {req_links}")
            self.logger.log(f"  Уникальных изображений: {len(self.image_cache)}")
            self.logger.log(f"  Ошибок/предупреждений валидации: {len(errors)}")
            self.logger.log("  Источники имён:")
            for source, count in sorted(self.name_sources.items()):
                self.logger.log(f"    {source}: {count}")
            self.logger.log("  Источники имён ammo-pack:")
            for source, count in sorted(self.ammo_name_sources.items()):
                self.logger.log(f"    {source}: {count}")

            self.logger.log("Парсинг модификаций завершён успешно")
            return True

        except Exception as exc:
            self.logger.log(f"Ошибка парсинга модификаций: {exc}", "error")
            raise
