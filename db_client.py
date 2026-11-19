import csv
import os
import requests
import jwt
import time
from typing import Dict, List, Optional, Any
from utils import Constants

class PostgrestClient:
    def __init__(self, base_url: str, api_key: Optional[str] = None, jwt_secret: Optional[str] = None):
        self.base_url = base_url.rstrip('/')
        self.session = requests.Session()
        self.session.trust_env = False
        
        headers = {'Content-Type': 'application/json'}
        
        # Добавляем аутентификацию для парсера
        if api_key and jwt_secret:
            payload = {
                'role': 'parser_role',
                'aud': 'postgrest',
                'exp': int(time.time()) + 3600 
            }
            token = jwt.encode(payload, jwt_secret, algorithm='HS256')
            headers['Authorization'] = f'Bearer {token}'
            print("Парсер авторизован с JWT токеном")
        elif api_key:
            headers['Authorization'] = f'Bearer {api_key}'
            print("Парсер авторизован с API ключом")
        else:
            print("Работа без аутентификации (только чтение)")
            
        self.session.headers.update(headers)

    def delete_all(self, table: str):
        """Удаление всех записей из таблицы"""
        url = f"{self.base_url}/{table}"
        r = self.session.delete(url)
        r.raise_for_status()
        print(f"Очищена таблица {table}")
        return r.status_code

    def _post(self, path: str, data: List[Dict[str, Any]]):
        """POST запрос"""
        url = f"{self.base_url}/{path}"
        r = self.session.post(url, json=data)
        r.raise_for_status()
        if r.text:
            try:
                return r.json()
            except ValueError:
                return r.status_code
        return r.status_code

    def _get(self, path: str, params: Optional[Dict[str, str]] = None):
        """GET запрос"""
        url = f"{self.base_url}/{path}"
        r = self.session.get(url, params=params)
        r.raise_for_status()
        return r.json()

    def _patch(self, path: str, data: Dict[str, Any]):
        """PATCH запрос"""
        url = f"{self.base_url}/{path}"
        r = self.session.patch(url, json=data)
        r.raise_for_status()
        if r.text:
            try:
                return r.json()
            except ValueError:
                return r.status_code
        return r.status_code

    def upsert_vehicle_types(self, vehicle_types: List[str]):
        """Вставка типов техники с поддержкой английских названий"""
        payload = []
        for vt in vehicle_types:
            eng_name = Constants.VEHICLE_TYPE_ENG_MAPPING.get(vt, vt)
            payload.append({
                'name': vt,
                'name_eng': eng_name
            })
        
        result = self._post('vehicle_types', payload)
        print(f"Загружено {len(vehicle_types)} типов техники с английскими названиями")
        return result

    def upsert_nations(self, nations: List[Dict[str, str]]):
        """Вставка наций"""
        result = self._post('nations', nations)
        print(f"Загружено {len(nations)} наций")
        return result

    def upsert_version(self, version_data: str):
        """Вставка данных о версии"""
        try:
            payload = [{'version_number': version_data.strip()}]
            result = self._post('version', payload)
            print(f"Загружена версия: {version_data.strip()}")
            return result
        except Exception as e:
            print(f"Ошибка загрузки версии: {e}")
            return None

    def fetch_map(self, table: str, key_field: str = 'name') -> Dict[str, int]:
        """Получение справочника key -> id"""
        data = self._get(table, params={'select': f"id,{key_field}"})
        mapping = {rec[key_field]: rec['id'] for rec in data}
        print(f"✅ Загружен справочник {table}: {len(mapping)} записей")
        return mapping

    def insert_nodes(self, nodes_payload: List[Dict[str, Any]]):
        """Вставка узлов техники"""
        return self._post('nodes', nodes_payload)

    def insert_node_dependencies(self, deps_payload: List[Dict[str, Any]]):
        """Вставка зависимостей между узлами"""
        result = self._post('node_dependencies', deps_payload)
        print(f"Загружено {len(deps_payload)} зависимостей")
        return result

    def insert_rank_requirements(self, reqs_payload: List[Dict[str, Any]]):
        """Вставка требований по рангам"""
        result = self._post('rank_requirements', reqs_payload)
        print(f"Загружено {len(reqs_payload)} требований по рангам")
        return result

    def insert_in_batches(self, table: str, payload: List[Dict[str, Any]],
                          batch_size: int = 500):
        """Вставка больших наборов строк батчами"""
        total = len(payload)
        for start in range(0, total, batch_size):
            batch = payload[start:start + batch_size]
            try:
                self._post(table, batch)
            except Exception as e:
                print(f"Ошибка вставки {table}, батч {start // batch_size + 1}: {e}")
                raise
            print(f"{table}: {min(start + batch_size, total)}/{total}")
        return total

    def insert_vehicle_modifications(self, payload: List[Dict[str, Any]]):
        """Вставка модификаций техники"""
        return self.insert_in_batches('vehicle_modifications', payload)

    def insert_vehicle_modification_meta(self, payload: List[Dict[str, Any]]):
        """Вставка метаданных модификаций техники"""
        return self.insert_in_batches('vehicle_modification_meta', payload)

    def test_connection(self):
        """Тест подключения и прав доступа"""
        try:
            response = self._get("nodes", params={'limit': '1'})
            print("Чтение работает")
            
            test_nation = {
                "name": "TEST_NATION_DELETE_ME",  
                "image_url": "test.png"
            }
            
            try:
                self._post("nations", [test_nation])
                print("Запись работает")
                self.session.delete(f"{self.base_url}/nations?name=eq.TEST_NATION_DELETE_ME")
            except Exception as e:
                print(f"Ошибка записи: {e}")
                
        except Exception as e:
            print(f"Ошибка подключения: {e}")


def load_version_data(version_csv_path: str = 'version.csv') -> Optional[str]:
    """Загружает данные версии из CSV файла"""
    try:
        with open(version_csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                version_number = row.get('version_number', '').strip()
                if version_number:
                    print(f"Загружена версия из {version_csv_path}: {version_number}")
                    return version_number
        print(f"Версия не найдена в {version_csv_path}")
        return None
    except FileNotFoundError:
        print(f"Файл {version_csv_path} не найден, пропуск версии")
        return None
    except Exception as e:
        print(f"Ошибка чтения файла версии {version_csv_path}: {e}")
        return None


def upload_modifications(client: PostgrestClient,
                         node_map: Dict[str, int],
                         modifications_csv: str = "vehicle_modifications.csv",
                         meta_csv: str = "vehicle_modification_meta.csv") -> tuple:
    """Загрузка модификаций и их метаданных после вставки nodes."""
    if not os.path.exists(modifications_csv) or not os.path.exists(meta_csv):
        print(
            f"Файлы {modifications_csv} / {meta_csv} не найдены, "
            "загрузка модификаций пропущена"
        )
        return 0, 0

    def safe_int(value, default=0):
        if value is None or value == "":
            return default
        try:
            return int(value)
        except (TypeError, ValueError):
            return default

    node_map_lower = {str(key).lower(): value for key, value in node_map.items()}

    meta_payload = []
    skipped_meta = 0
    with open(meta_csv, "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            external_id = (row.get("node_external_id") or "").strip().lower()
            if not external_id:
                continue
            if external_id not in node_map_lower:
                skipped_meta += 1
                continue
            meta_payload.append({
                "node_id": node_map_lower[external_id],
                "talisman_cost_ge": safe_int(row.get("talisman_cost_ge")),
                "need_buy_tier2": safe_int(row.get("need_buy_tier2")),
                "need_buy_tier3": safe_int(row.get("need_buy_tier3")),
                "need_buy_tier4": safe_int(row.get("need_buy_tier4")),
            })

    modifications_payload = []
    modifications_validation = []
    modifications_by_node: Dict[str, set] = {}
    skipped_modifications = 0
    with open(modifications_csv, "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            external_id = (row.get("node_external_id") or "").strip().lower()
            mod_id = (row.get("mod_id") or "").strip()
            if not external_id or not mod_id:
                continue
            if external_id not in node_map_lower:
                skipped_modifications += 1
                continue
            req_mod_id = (row.get("req_mod_id") or "").strip() or None
            record = {
                "node_id": node_map_lower[external_id],
                "mod_id": mod_id,
                "name_ru": row.get("name_ru") or mod_id,
                "name_en": row.get("name_en") or mod_id,
                "image_url": row.get("image_url") or "",
                "research_rp": safe_int(row.get("research_rp")),
                "req_mod_id": req_mod_id,
                "tier": safe_int(row.get("tier"), 1),
                "category": row.get("category") or "",
                "gui_pos_x": safe_int(row.get("gui_pos_x")),
                "gui_pos_y": safe_int(row.get("gui_pos_y")),
            }
            modifications_payload.append(record)
            modifications_validation.append((external_id, record))
            modifications_by_node.setdefault(external_id, set()).add(mod_id)

    for external_id, record in modifications_validation:
        req_mod_id = record["req_mod_id"]
        if req_mod_id and req_mod_id not in modifications_by_node.get(external_id, set()):
            raise ValueError(
                f"{external_id}/{record['mod_id']}: req_mod_id '{req_mod_id}' "
                "отсутствует в наборе модификаций этого узла"
            )

    if skipped_meta or skipped_modifications:
        print(
            "Пропущено строк модификаций для отсутствующих узлов: "
            f"meta={skipped_meta}, modifications={skipped_modifications}"
        )

    if meta_payload:
        client.insert_vehicle_modification_meta(meta_payload)
    else:
        print("Нет строк vehicle_modification_meta для загрузки")

    if modifications_payload:
        client.insert_vehicle_modifications(modifications_payload)
    else:
        print("Нет строк vehicle_modifications для загрузки")

    return len(meta_payload), len(modifications_payload)


def upload_all_data(config: Dict[str, str],
                    merged_csv: str = "vehicles_merged.csv",
                    deps_csv: str = "dependencies.csv",
                    rank_csv: str = "rank_requirements.csv",
                    country_csv: str = "country_flags.csv",
                    version_csv: str = "version.csv",
                    modifications_csv: str = "vehicle_modifications.csv",
                    modifications_meta_csv: str = "vehicle_modification_meta.csv"):
    """
    Полная заливка данных через PostgREST с аутентификацией парсера
    """
    base_url = config.get('base_url')
    api_key = config.get('parser_api_key')
    jwt_secret = config.get('jwt_secret')
    
    if not base_url:
        raise ValueError("В config не указан base_url для PostgREST")
    
    if not api_key:
        print("ВНИМАНИЕ: parser_api_key не указан в config")
    
    if not jwt_secret:
        print("ВНИМАНИЕ: jwt_secret не указан в config")
    
    # Создаем клиент с JWT токеном
    client = PostgrestClient(base_url, api_key, jwt_secret)
    
    # Тестируем подключение
    print("Тестирование подключения...")
    client.test_connection()
    
    print("\n🚀 Начинаем загрузку данных...")

    # 1) Очистка всех таблиц в правильном порядке
    print("\nОчистка таблиц...")
    for tbl in [
        'vehicle_modifications',
        'vehicle_modification_meta',
        'node_dependencies',
        'rank_requirements',
        'nodes',
        'nations',
        'vehicle_types',
        'version',
    ]:
        try:
            client.delete_all(tbl)
        except Exception as e:
            if tbl in ('vehicle_modifications', 'vehicle_modification_meta') and (
                'PGRST205' in str(e) or 'Could not find the table' in str(e)
            ):
                print(
                    "Таблицы модификаций не найдены. Примените миграцию "
                    "WTExpCalc_db/migrations/001_vehicle_modifications.sql"
                )
            print(f"Ошибка очистки таблицы {tbl}: {e}")
            raise

    # 2) Читаем merged CSV для извлечения уникальных типов техники
    print(f"\nЧитаю данные из {merged_csv}...")
    try:
        with open(merged_csv, 'r', encoding='utf-8') as f:
            merged_data = list(csv.DictReader(f))
        print(f"Найдено {len(merged_data)} записей для обработки")
    except FileNotFoundError:
        print(f"Файл {merged_csv} не найден")
        raise

    # 3) Извлекаем уникальные типы техники в правильном порядке
    # Определяем правильный порядок типов техники
    vehicle_types_order = [
        'Авиация',
        'Наземная техника', 
        'Вертолёты',
        'Малый флот',
        'Большой флот'
    ]

    # Проверяем какие типы есть в данных
    vehicle_types_in_data = set(row['vehicle_category'] for row in merged_data if row.get('vehicle_category'))

    # Берем только те типы, которые есть в данных, в правильном порядке
    vehicle_types = [vt for vt in vehicle_types_order if vt in vehicle_types_in_data]
    
    print(f"\nЗагружаю vehicle_types: {vehicle_types}")
    client.upsert_vehicle_types(vehicle_types)

    # 4) nations из country_flags.csv
    print(f"\nЗагружаю nations из {country_csv}...")
    nations_payload = []
    try:
        with open(country_csv, 'r', encoding='utf-8') as f:
            for row in csv.DictReader(f):
                nations_payload.append({
                    'name': row['country'].strip(),
                    'image_url': row['flag_image_url'].strip()
                })
        client.upsert_nations(nations_payload)
    except FileNotFoundError:
        print(f"Файл {country_csv} не найден")
        raise

    # 5) version из version.csv
    print(f"\nЗагружаю версию из {version_csv}...")
    version_data = load_version_data(version_csv)
    if version_data:
        client.upsert_version(version_data)

    # 6) Получаем справочники
    print("\nЗагружаю справочники...")
    vt_map = client.fetch_map('vehicle_types', key_field='name')
    nat_map = client.fetch_map('nations', key_field='name')

    # 7) Подготавливаем узлы для вставки
    nodes_payload = []
    
    for nd in merged_data:
        external_id = nd.get('external_id', '').strip()
        if not external_id:
            print(f"Пропущена запись без external_id: {nd}")
            continue

        country_key = nd.get('country', '').strip()
        if country_key not in nat_map:
            print(f"Узел {external_id}: неизвестная страна '{country_key}'")
            continue

        vehicle_category = nd.get('vehicle_category', '').strip()
        if vehicle_category not in vt_map:
            print(f"Узел {external_id}: неизвестный vehicle_type '{vehicle_category}'")
            continue

        # Безопасное преобразование чисел
        def safe_int(value):
            if value is None or value == '':
                return None
            try:
                return int(value)
            except (ValueError, TypeError):
                return None

        def safe_float(value):
            if value is None or value == '':
                return None
            try:
                return float(str(value).replace(',', '.'))
            except (ValueError, TypeError):
                return None

        nodes_payload.append({
            'external_id': external_id,
            'name': nd.get('name') or external_id,
            'name_eng': nd.get('name_eng') or external_id,  # НОВОЕ ПОЛЕ
            'type': nd.get('type', 'vehicle'),
            'tech_category': nd.get('tech_category', 'standard'),
            'nation_id': nat_map[country_key],
            'vehicle_type_id': vt_map[vehicle_category],
            'rank': safe_int(nd.get('rank')),
            'silver_cost': safe_int(nd.get('silver')),
            'required_exp': safe_int(nd.get('required_exp')),
            'image_url': nd.get('image_url') or None,
            'br': safe_float(nd.get('battle_rating')),
            'column_index': safe_int(nd.get('column')),
            'row_index': safe_int(nd.get('row')),
            'order_in_folder': safe_int(nd.get('order_in_folder')),
        })

    # 8) Вставляем узлы батчами
    print(f"\nВставка {len(nodes_payload)} узлов...")
    batch_size = 100
    for i in range(0, len(nodes_payload), batch_size):
        batch = nodes_payload[i:i + batch_size]
        try:
            client.insert_nodes(batch)
            print(f"Обработано {min(i + batch_size, len(nodes_payload))}/{len(nodes_payload)} записей")
        except Exception as e:
            print(f"Ошибка вставки батча {i//batch_size + 1}: {e}")
            # Пробуем вставить по одной записи для диагностики
            for idx, rec in enumerate(batch):
                try:
                    client.insert_nodes([rec])
                except Exception as single_e:
                    print(f"Ошибка вставки узла {rec['external_id']}: {single_e}")
                    raise

    # 9) Обновление parent_id
    print("\nОбновление parent_id...")
    node_map = client.fetch_map('nodes', key_field='external_id')
    updated_count = 0
    
    for nd in merged_data:
        external_id = nd.get('external_id', '').strip()
        parent_external_id = nd.get('parent_external_id', '').strip()
        
        if external_id in node_map and parent_external_id and parent_external_id in node_map:
            try:
                client._patch(f"nodes?external_id=eq.{external_id}",
                              {'parent_id': node_map[parent_external_id]})
                print(f"Обновление связей {external_id}. Количество обновленных юнитов: {updated_count}")
                updated_count += 1
            except Exception as e:
                print(f"Ошибка обновления parent_id для {external_id}: {e}")
    
    print(f"Обновлено {updated_count} связей parent_id")

    # 10) Модификации техники и метаданные
    print("\nЗагрузка модификаций техники...")
    meta_count = 0
    mods_count = 0
    try:
        meta_count, mods_count = upload_modifications(
            client,
            node_map,
            modifications_csv=modifications_csv,
            meta_csv=modifications_meta_csv,
        )
    except Exception as e:
        print(f"Ошибка загрузки модификаций: {e}")
        raise

    # 11) node_dependencies
    print(f"\nЗагрузка зависимостей из {deps_csv}...")
    deps = []
    
    try:
        with open(deps_csv, 'r', encoding='utf-8') as f:
            for row in csv.DictReader(f):
                node_external_id = row.get('node_external_id', '').strip()
                prerequisite_external_id = row.get('prerequisite_external_id', '').strip()

                if node_external_id in node_map and prerequisite_external_id in node_map:
                    deps.append({
                        'node_id': node_map[node_external_id],
                        'prerequisite_node_id': node_map[prerequisite_external_id]
                    })
        
        if deps:
            client.insert_node_dependencies(deps)
        else:
            print("Зависимости не найдены")
            
    except FileNotFoundError:
        print(f"Файл {deps_csv} не найден, пропуск зависимостей")

    # 12) rank_requirements
    print(f"\nЗагрузка требований по рангам из {rank_csv}...")
    rr = []
    
    try:
        with open(rank_csv, 'r', encoding='utf-8') as f:
            for row in csv.DictReader(f):
                nation_name = row.get('nation', '').strip()
                vehicle_type_name = row.get('vehicle_type', '').strip()
                
                if nation_name not in nat_map:
                    print(f"Пропущено требование: неизвестная страна '{nation_name}'")
                    continue
                if vehicle_type_name not in vt_map:
                    print(f"Пропущено требование: неизвестный тип '{vehicle_type_name}'")
                    continue
                    
                rr.append({
                    'nation_id': nat_map[nation_name],
                    'vehicle_type_id': vt_map[vehicle_type_name],
                    'target_rank': int(row['target_rank']),
                    'previous_rank': int(row['previous_rank']),
                    'required_units': int(row['required_units']),
                })
        
        if rr:
            client.insert_rank_requirements(rr)
        else:
            print("Требования по рангам не найдены")
            
    except FileNotFoundError:
        print(f"Файл {rank_csv} не найден, пропуск требований по рангам")

    print("\nВсё успешно загружено через PostgREST!")
    
    print(f"\nИтоговая статистика загрузки:")
    print(f"   - Типов техники: {len(vehicle_types)}")
    print(f"   - Наций: {len(nations_payload)}")
    print(f"   - Узлов техники: {len(nodes_payload)}")
    print(f"   - Зависимостей: {len(deps)}")
    print(f"   - Требований по рангам: {len(rr)}")
    print(f"   - Модификаций техники: {mods_count}")
    print(f"   - Метаданных модификаций: {meta_count}")
    print(f"   - Версия: {version_data if version_data else 'не загружена'}")
    print(f"   - Связей parent_id: {updated_count}")