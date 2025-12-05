# ecg_simple_database.py
import os
import wfdb
import numpy as np
import psycopg2
from psycopg2.extras import execute_batch
from pathlib import Path
import json
from datetime import datetime
import logging
import re
import time
import pandas as pd
import sys
import argparse

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('ecg_simple_database.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class ECGSimpleDatabase:
    def __init__(self):
        self.db_config = {
            'host': 'localhost',
            'database': 'ecg_records',  # Переименовано в ecg_records
            'user': 'postgres',
            'password': '12345678',
            'port': 5432
        }
        self.conn = None
        
        # Пути к датасетам
        self.dataset_paths = {
            'ptb_diagnostic': Path('D:/Downloads/ptb-diagnostic-ecg-database-1.0.0/ptb-diagnostic-ecg-database-1.0.0'),
            'ptb_xl': Path('D:/Downloads/ptb-xl-a-large-publicly-available-electrocardiography-dataset-1.0.1'),
            'st_petersburg': Path('D:/Downloads/st-petersburg-incart-12-lead-arrhythmia-database-1.0.0'),
            'arrhythmia': Path('D:/Downloads/a-large-scale-12-lead-electrocardiogram-database-for-arrhythmia-study-1.0.0/a-large-scale-12-lead-electrocardiogram-database-for-arrhythmia-study-1.0.0'),
            'lobachevsky': Path('D:/Downloads/lobachevsky-university-electrocardiography-database-1.0.1/lobachevsky-university-electrocardiography-database-1.0.1')
        }
    
    def test_connection(self):
        """Тестирование подключения к PostgreSQL"""
        try:
            test_config = self.db_config.copy()
            test_config['database'] = 'postgres'
            
            conn = psycopg2.connect(**test_config)
            conn.close()
            logger.info("Успешное подключение к PostgreSQL")
            return True
        except Exception as e:
            logger.error(f"Ошибка подключения к PostgreSQL: {e}")
            return False
    
    def create_database(self):
        """Создание базы данных"""
        try:
            config = self.db_config.copy()
            config['database'] = 'postgres'
            
            conn = psycopg2.connect(**config)
            conn.autocommit = True
            cur = conn.cursor()
            
            cur.execute("SELECT 1 FROM pg_catalog.pg_database WHERE datname = 'ecg_records'")  # Переименовано
            exists = cur.fetchone()
            
            if not exists:
                cur.execute("CREATE DATABASE ecg_records ENCODING 'UTF8' TEMPLATE template0")  # Переименовано
                logger.info("База данных 'ecg_records' создана")
            else:
                logger.info("База данных 'ecg_records' уже существует")
            
            cur.close()
            conn.close()
            return True
            
        except Exception as e:
            logger.error(f"Ошибка создания БД: {e}")
            return False
    
    def connect_db(self):
        """Подключение к базе данных"""
        try:
            self.conn = psycopg2.connect(**self.db_config)
            logger.info("Успешное подключение к базе данных")
            return True
        except Exception as e:
            logger.error(f"Ошибка подключения к БД: {e}")
            return False
    
    def initialize_schema(self):
        """Инициализация схемы базы данных с отдельными таблицами для каждого датасета"""
        if not self.connect_db():
            return False
            
        try:
            cur = self.conn.cursor()
            
            # Отдельные таблицы пациентов для каждого датасета
            datasets = ['ptb_diagnostic', 'ptb_xl', 'st_petersburg', 'arrhythmia', 'lobachevsky']
            
            for dataset in datasets:
                # Таблица пациентов для каждого датасета
                cur.execute(f"""
                    CREATE TABLE IF NOT EXISTS {dataset}_patients (
                        id SERIAL PRIMARY KEY,
                        patient_id VARCHAR(50) UNIQUE NOT NULL,
                        gender VARCHAR(10),
                        age INTEGER,
                        diagnosis TEXT,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """)
                
                # Таблица записей ЭКГ для каждого датасета с отдельными полями
                cur.execute(f"""
                    CREATE TABLE IF NOT EXISTS {dataset}_ecg_records (
                        id SERIAL PRIMARY KEY,
                        patient_id INTEGER REFERENCES {dataset}_patients(id),
                        record_name VARCHAR(100) NOT NULL,
                        
                        -- Основная информация о записи (из первой строки .hea)
                        num_signals INTEGER,
                        sampling_rate INTEGER,
                        num_samples INTEGER,
                        
                        -- Информация о сигналах
                        lead_name VARCHAR(10) NOT NULL,
                        filename VARCHAR(255),
                        format_type VARCHAR(50),
                        adc_gain VARCHAR(100),
                        adc_resolution INTEGER,
                        adc_zero INTEGER,
                        baseline_value INTEGER,
                        checksum_value INTEGER,
                        signal_index INTEGER,
                        
                        -- Временной ряд
                        signal_data JSONB NOT NULL,
                        
                        -- Метаданные
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        
                        UNIQUE(record_name, lead_name)
                    )
                """)
            
            # Создаем индексы для оптимизации
            indexes = []
            for dataset in datasets:
                indexes.extend([
                    f"CREATE INDEX IF NOT EXISTS idx_{dataset}_patients_id ON {dataset}_patients(patient_id)",
                    f"CREATE INDEX IF NOT EXISTS idx_{dataset}_ecg_patient ON {dataset}_ecg_records(patient_id)",
                    f"CREATE INDEX IF NOT EXISTS idx_{dataset}_ecg_name ON {dataset}_ecg_records(record_name)",
                    f"CREATE INDEX IF NOT EXISTS idx_{dataset}_ecg_lead ON {dataset}_ecg_records(lead_name)",
                    f"CREATE INDEX IF NOT EXISTS idx_{dataset}_ecg_signal_data ON {dataset}_ecg_records USING GIN(signal_data)"
                ])
            
            for index_sql in indexes:
                cur.execute(index_sql)
            
            self.conn.commit()
            cur.close()
            logger.info("Схема базы данных успешно инициализирована")
            return True
            
        except Exception as e:
            logger.error(f"Ошибка инициализации схемы: {e}")
            if self.conn:
                self.conn.rollback()
            return False
        finally:
            self.close()
    
    def parse_hea_file_detailed(self, header_file_path):
        """Детальный парсинг .hea файлов с извлечением всех данных"""
        try:
            with open(header_file_path, 'r', encoding='utf-8', errors='ignore') as f:
                lines = f.readlines()
            
            if not lines:
                return None
            
            # Парсим первую строку
            first_line = lines[0].strip().split()
            if len(first_line) < 4:
                return None
            
            record_info = {
                'record_name': first_line[0],
                'num_signals': int(first_line[1]),
                'sampling_rate': int(first_line[2]),
                'num_samples': int(first_line[3])
            }
            
            # Парсим сигнальные строки
            signals_info = []
            for line in lines[1:]:
                line = line.strip()
                if line and not line.startswith('#'):
                    parts = line.split()
                    if len(parts) >= 8:
                        signal_data = {
                            'filename': parts[0],
                            'format_type': parts[1],
                            'adc_gain': parts[2],
                            'adc_resolution': int(parts[3]),
                            'adc_zero': int(parts[4]),
                            'baseline_value': int(parts[5]),
                            'checksum_value': int(parts[6]),
                            'lead_name': parts[8] if len(parts) > 8 else 'unknown'
                        }
                        signals_info.append(signal_data)
            
            # Парсим комментарии для извлечения информации о пациенте
            patient_info = self.extract_patient_info_from_comments(lines)
            
            return {
                'record_info': record_info,
                'signals_info': signals_info,
                'patient_info': patient_info
            }
            
        except Exception as e:
            logger.error(f"Ошибка парсинга .hea файла {header_file_path}: {e}")
            return None
    
    def extract_patient_info_from_comments(self, lines):
        """Извлечение информации о пациенте из комментариев"""
        patient_info = {}
        
        for line in lines:
            line = line.strip()
            if line.startswith('#'):
                comment = line[1:].strip()
                
                # Парсим возраст
                age_match = re.search(r'age:\s*(\d+)', comment, re.IGNORECASE)
                if age_match:
                    patient_info['age'] = int(age_match.group(1))
                
                # Парсим пол
                sex_match = re.search(r'sex:\s*([MFmf])', comment, re.IGNORECASE)
                if sex_match:
                    sex = sex_match.group(1).upper()
                    patient_info['gender'] = 'male' if sex == 'M' else 'female'
                
                # Парсим диагноз
                if 'diagnos' in comment.lower() or 'Dx:' in comment:
                    patient_info['diagnosis'] = comment
        
        return patient_info
    
    def process_signal_data(self, signal_array):
        """Обработка сигнальных данных для хранения в БД"""
        try:
            if signal_array is None or len(signal_array) == 0:
                return []
            
            # Сохраняем все данные
            signal_list = signal_array.tolist()
            
            # Ограничиваем точность и обрабатываем NaN
            if isinstance(signal_list, list):
                processed_signal = []
                for x in signal_list:
                    if x is not None and not np.isnan(x):
                        processed_signal.append(round(float(x), 4))
                    else:
                        processed_signal.append(0.0)
                return processed_signal
            
            return []
            
        except Exception as e:
            logger.error(f"Ошибка обработки сигнальных данных: {e}")
            return []
    
    def generate_patient_id(self, original_id, dataset_source):
        """Генерация patient_id по принципу p_xxxxxxxxxxxx"""
        # Очищаем ID от нечисловых символов и дополняем нулями до 12 цифр
        clean_id = re.sub(r'\D', '', str(original_id))
        padded_id = clean_id.zfill(12)
        return f"p_{padded_id}"
    
    def insert_or_get_patient(self, original_patient_id, dataset_source, gender=None, age=None, diagnosis=None):
        """Вставка или получение существующего пациента"""
        try:
            # Генерируем patient_id по принципу p_xxxxxxxxxxxx
            patient_id = self.generate_patient_id(original_patient_id, dataset_source)
            
            patient_table = f"{dataset_source}_patients"
            
            cur = self.conn.cursor()
            cur.execute(f"SELECT id FROM {patient_table} WHERE patient_id = %s", (patient_id,))
            result = cur.fetchone()
            
            if result:
                patient_db_id = result[0]
                cur.close()
                logger.debug(f"Пациент {patient_id} уже существует, ID: {patient_db_id}")
                return patient_db_id
            
            # Создаем нового пациента
            cur.execute(f"""
                INSERT INTO {patient_table} 
                (patient_id, gender, age, diagnosis)
                VALUES (%s, %s, %s, %s)
                RETURNING id
            """, (
                patient_id,
                gender,
                age,
                diagnosis
            ))
            
            result = cur.fetchone()
            patient_db_id = result[0] if result else None
            
            self.conn.commit()
            cur.close()
            logger.info(f"Создан новый пациент {patient_id} в датасете {dataset_source}")
            return patient_db_id
            
        except Exception as e:
            logger.error(f"Ошибка вставки/получения пациента: {e}")
            self.conn.rollback()
            return None
    
    def process_single_record(self, patient_db_id, hea_file, dataset_source):
        """Обработка одной записи ЭКГ со всеми сигналами"""
        try:
            hea_data = self.parse_hea_file_detailed(hea_file)
            if not hea_data:
                return None
            
            record_path = str(hea_file).replace('.hea', '')
            
            # Проверяем существование файла данных
            dat_file = Path(f"{record_path}.dat")
            if not dat_file.exists():
                # Пробуем другие расширения
                for ext in ['.mat', '.xyz']:
                    alt_file = Path(f"{record_path}{ext}")
                    if alt_file.exists():
                        record_path = str(alt_file).replace(ext, '')
                        break
                else:
                    logger.warning(f"Файл данных не найден для: {record_path}")
                    return None
            
            record_table = f"{dataset_source}_ecg_records"
            
            # Проверяем существование записи (проверяем по первому отведению)
            cur = self.conn.cursor()
            if hea_data['signals_info']:
                first_lead = hea_data['signals_info'][0]['lead_name']
                cur.execute(f"SELECT id FROM {record_table} WHERE record_name = %s AND lead_name = %s", 
                           (hea_data['record_info']['record_name'], first_lead))
                existing_record = cur.fetchone()
                if existing_record:
                    cur.close()
                    return existing_record[0]
            
            # Загружаем сигнальные данные
            try:
                record = wfdb.rdrecord(str(record_path))
                logger.info(f"Загружена запись: {hea_data['record_info']['record_name']}")
            except Exception as e:
                logger.warning(f"Не удалось загрузить запись {record_path}: {e}")
                cur.close()
                return None
            
            # Обрабатываем все сигналы и вставляем отдельные записи для каждого отведения
            records_processed = 0
            
            for signal_idx, signal_info in enumerate(hea_data['signals_info']):
                if signal_idx < record.p_signal.shape[1]:
                    try:
                        channel_signal = record.p_signal[:, signal_idx]
                        processed_signal = self.process_signal_data(channel_signal)
                        
                        lead_name = signal_info['lead_name']
                        
                        # Вставляем отдельную запись для каждого отведения
                        cur.execute(f"""
                            INSERT INTO {record_table} 
                            (patient_id, record_name, num_signals, sampling_rate, num_samples,
                             lead_name, filename, format_type, adc_gain, adc_resolution, 
                             adc_zero, baseline_value, checksum_value, signal_index, signal_data)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                            RETURNING id
                        """, (
                            patient_db_id,
                            hea_data['record_info']['record_name'],
                            hea_data['record_info']['num_signals'],
                            hea_data['record_info']['sampling_rate'],
                            hea_data['record_info']['num_samples'],
                            lead_name,
                            signal_info['filename'],
                            signal_info['format_type'],
                            signal_info['adc_gain'],
                            signal_info['adc_resolution'],
                            signal_info['adc_zero'],
                            signal_info['baseline_value'],
                            signal_info['checksum_value'],
                            signal_idx,
                            json.dumps(processed_signal)
                        ))
                        
                        records_processed += 1
                        
                    except Exception as e:
                        logger.warning(f"Ошибка обработки сигнала {signal_idx} (отведение {lead_name}): {e}")
                        continue
            
            self.conn.commit()
            cur.close()
            
            logger.info(f"Обработана запись: {hea_data['record_info']['record_name']} "
                       f"({records_processed} отведений)")
            return records_processed
            
        except Exception as e:
            logger.error(f"Ошибка обработки записи {hea_file}: {e}")
            if self.conn:
                self.conn.rollback()
            return None
    
    def load_ptb_diagnostic_dataset(self):
        """Загрузка PTB Diagnostic датасета"""
        dataset_path = self.dataset_paths['ptb_diagnostic']
        if not dataset_path.exists():
            logger.error(f"PTB Diagnostic датасет не найден: {dataset_path}")
            return 0
        
        if not self.connect_db():
            return 0
        
        try:
            hea_files = list(dataset_path.rglob("*.hea"))
            processed_count = 0
            
            for hea_file in hea_files:
                try:
                    hea_data = self.parse_hea_file_detailed(hea_file)
                    if not hea_data:
                        continue
                    
                    # Извлекаем информацию о пациенте
                    patient_info = hea_data.get('patient_info', {})
                    gender = patient_info.get('gender')
                    age = patient_info.get('age')
                    diagnosis = patient_info.get('diagnosis')
                    
                    # Используем record_name как original_patient_id
                    original_patient_id = hea_data['record_info']['record_name']
                    
                    # Вставляем пациента
                    patient_db_id = self.insert_or_get_patient(
                        original_patient_id, 'ptb_diagnostic', gender, age, diagnosis
                    )
                    
                    if patient_db_id:
                        records_count = self.process_single_record(patient_db_id, hea_file, 'ptb_diagnostic')
                        if records_count:
                            processed_count += 1  # Считаем количество записей, а не отведений
                    
                    if processed_count % 10 == 0:
                        logger.info(f"Обработано записей PTB Diagnostic: {processed_count}")
                        
                except Exception as e:
                    logger.error(f"Ошибка обработки файла {hea_file}: {e}")
                    continue
            
            logger.info(f"PTB Diagnostic завершен. Обработано записей: {processed_count}")
            return processed_count
            
        except Exception as e:
            logger.error(f"Ошибка загрузки PTB Diagnostic: {e}")
            return 0
        finally:
            self.close()
    
    def load_ptb_xl_dataset(self, sample_size=50):
        """Загрузка PTB-XL датасета"""
        dataset_path = self.dataset_paths['ptb_xl']
        if not dataset_path.exists():
            logger.error(f"PTB-XL датасет не найден: {dataset_path}")
            return 0
        
        # Ищем CSV файл с метаданными
        csv_files = list(dataset_path.rglob("ptbxl_database.csv"))
        if not csv_files:
            logger.error("Не найден CSV файл с метаданными PTB-XL")
            return 0
        
        if not self.connect_db():
            return 0
        
        try:
            csv_file = csv_files[0]
            df = pd.read_csv(csv_file)
            sample_size = min(sample_size, len(df))
            df_sample = df.head(sample_size)
            
            processed_count = 0
            
            for idx, row in df_sample.iterrows():
                try:
                    original_patient_id = row.get('patient_id', f'unknown_{idx}')
                    
                    # Вставляем пациента
                    patient_db_id = self.insert_or_get_patient(
                        original_patient_id, 'ptb_xl',
                        gender=row.get('sex'),
                        age=row.get('age') if pd.notna(row.get('age')) else None,
                        diagnosis=self.extract_diagnosis_from_ptbxl(row)
                    )
                    
                    if patient_db_id:
                        # Ищем записи для этого пациента
                        ecg_id = row.get('ecg_id')
                        search_patterns = [f"**/*{ecg_id}*.hea", f"**/records*/*/{ecg_id}/*.hea"]
                        
                        for pattern in search_patterns:
                            hea_files = list(dataset_path.rglob(pattern))
                            for hea_file in hea_files:
                                records_count = self.process_single_record(patient_db_id, hea_file, 'ptb_xl')
                                if records_count:
                                    processed_count += 1
                                    break
                            if processed_count > 0:
                                break
                    
                    if processed_count % 10 == 0:
                        logger.info(f"Обработано записей PTB-XL: {processed_count}")
                        
                except Exception as e:
                    logger.error(f"Ошибка обработки пациента {idx}: {e}")
                    continue
            
            logger.info(f"PTB-XL завершен. Обработано записей: {processed_count}")
            return processed_count
            
        except Exception as e:
            logger.error(f"Ошибка загрузки PTB-XL: {e}")
            return 0
        finally:
            self.close()
    
    def extract_diagnosis_from_ptbxl(self, row):
        """Извлечение диагноза из PTB-XL"""
        diagnosis_fields = ['scp_codes', 'report', 'superdiagnostic', 'subdiagnostic']
        diagnosis = ""
        
        for field in diagnosis_fields:
            if field in row and pd.notna(row[field]):
                field_value = str(row[field])
                if field_value and field_value != 'nan':
                    if diagnosis:
                        diagnosis += f"; {field}: {field_value}"
                    else:
                        diagnosis = f"{field}: {field_value}"
        
        return diagnosis if diagnosis else "Не указан"
    
    def load_st_petersburg_dataset(self):
        """Загрузка St Petersburg датасета"""
        return self.load_generic_dataset('st_petersburg', 'st_petersburg')
    
    def load_arrhythmia_dataset(self):
        """Загрузка Arrhythmia датасета"""
        return self.load_generic_dataset('arrhythmia', 'arrhythmia')
    
    def load_lobachevsky_dataset(self):
        """Загрузка Lobachevsky датасета"""
        dataset_path = self.dataset_paths['lobachevsky']
        if not dataset_path.exists():
            logger.error(f"Lobachevsky датасет не найден: {dataset_path}")
            return 0
        
        # Ищем CSV файл с метаданными
        csv_files = list(dataset_path.rglob("ludb.csv"))
        if not csv_files:
            logger.error("Не найден CSV файл с метаданными Lobachevsky")
            return 0
        
        if not self.connect_db():
            return 0
        
        try:
            csv_file = csv_files[0]
            df = pd.read_csv(csv_file)
            processed_count = 0
            
            for idx, row in df.iterrows():
                try:
                    original_patient_id = row.get('ID', f'unknown_{idx}')
                    
                    # Вставляем пациента
                    patient_db_id = self.insert_or_get_patient(
                        original_patient_id, 'lobachevsky',
                        gender=row.get('Sex'),
                        age=row.get('Age') if pd.notna(row.get('Age')) else None,
                        diagnosis=row.get('Rhythms')  # Используем поле Rhythms как диагноз
                    )
                    
                    if patient_db_id:
                        # Ищем записи для этого пациента
                        record_id = row.get('ID')
                        if record_id:
                            hea_files = list(dataset_path.rglob(f"**/*{record_id}*.hea"))
                            for hea_file in hea_files:
                                records_count = self.process_single_record(patient_db_id, hea_file, 'lobachevsky')
                                if records_count:
                                    processed_count += 1
                                    break
                    
                    if processed_count % 10 == 0:
                        logger.info(f"Обработано записей Lobachevsky: {processed_count}")
                        
                except Exception as e:
                    logger.error(f"Ошибка обработки пациента {idx}: {e}")
                    continue
            
            logger.info(f"Lobachevsky завершен. Обработано записей: {processed_count}")
            return processed_count
            
        except Exception as e:
            logger.error(f"Ошибка загрузки Lobachevsky: {e}")
            return 0
        finally:
            self.close()
    
    def load_generic_dataset(self, dataset_key, dataset_source):
        """Загрузка generic датасета (St Petersburg, Arrhythmia)"""
        dataset_path = self.dataset_paths[dataset_key]
        if not dataset_path.exists():
            logger.error(f"{dataset_source} датасет не найден: {dataset_path}")
            return 0
        
        if not self.connect_db():
            return 0
        
        try:
            hea_files = list(dataset_path.rglob("*.hea"))
            processed_count = 0
            
            for hea_file in hea_files:
                try:
                    hea_data = self.parse_hea_file_detailed(hea_file)
                    if not hea_data:
                        continue
                    
                    # Извлекаем информацию о пациенте
                    patient_info = hea_data.get('patient_info', {})
                    gender = patient_info.get('gender')
                    age = patient_info.get('age')
                    diagnosis = patient_info.get('diagnosis')
                    
                    # Используем record_name как original_patient_id
                    original_patient_id = hea_data['record_info']['record_name']
                    
                    # Вставляем пациента
                    patient_db_id = self.insert_or_get_patient(
                        original_patient_id, dataset_source, gender, age, diagnosis
                    )
                    
                    if patient_db_id:
                        records_count = self.process_single_record(patient_db_id, hea_file, dataset_source)
                        if records_count:
                            processed_count += 1
                    
                    if processed_count % 10 == 0:
                        logger.info(f"Обработано записей {dataset_source}: {processed_count}")
                        
                except Exception as e:
                    logger.error(f"Ошибка обработки файла {hea_file}: {e}")
                    continue
            
            logger.info(f"{dataset_source} завершен. Обработано записей: {processed_count}")
            return processed_count
            
        except Exception as e:
            logger.error(f"Ошибка загрузки {dataset_source}: {e}")
            return 0
        finally:
            self.close()
    
    def load_all_datasets(self, sample_size=50):
        """Загрузка всех датасетов"""
        total_records = 0
        
        print("=== ЗАГРУЗКА PTB DIAGNOSTIC ===")
        total_records += self.load_ptb_diagnostic_dataset()
        
        print("=== ЗАГРУЗКА PTB-XL ===")
        total_records += self.load_ptb_xl_dataset(sample_size)
        
        print("=== ЗАГРУЗКА ST PETERSBURG ===")
        total_records += self.load_st_petersburg_dataset()
        
        print("=== ЗАГРУЗКА ARRHYTHMIA ===")
        total_records += self.load_arrhythmia_dataset()
        
        print("=== ЗАГРУЗКА LOBACHEVSKY ===")
        total_records += self.load_lobachevsky_dataset()
        
        print(f"=== ВСЕГО ЗАГРУЖЕНО ЗАПИСЕЙ: {total_records} ===")
        return total_records
    
    def get_database_stats(self):
        """Получение статистики базы данных"""
        if not self.connect_db():
            return None
        
        try:
            cur = self.conn.cursor()
            
            stats = {}
            
            datasets = ['ptb_diagnostic', 'ptb_xl', 'st_petersburg', 'arrhythmia', 'lobachevsky']
            
            # Статистика по датасетам
            for dataset in datasets:
                # Пациенты
                cur.execute(f"SELECT COUNT(*) FROM {dataset}_patients")
                stats[f'{dataset}_patients'] = cur.fetchone()[0]
                
                # Уникальные записи ЭКГ (по record_name)
                cur.execute(f"SELECT COUNT(DISTINCT record_name) FROM {dataset}_ecg_records")
                stats[f'{dataset}_records'] = cur.fetchone()[0]
                
                # Всего отведений
                cur.execute(f"SELECT COUNT(*) FROM {dataset}_ecg_records")
                stats[f'{dataset}_leads'] = cur.fetchone()[0]
                
                # Уникальные отведения
                cur.execute(f"SELECT COUNT(DISTINCT lead_name) FROM {dataset}_ecg_records")
                stats[f'{dataset}_unique_leads'] = cur.fetchone()[0]
            
            # Общая статистика
            total_patients = sum(stats[f'{dataset}_patients'] for dataset in datasets)
            total_records = sum(stats[f'{dataset}_records'] for dataset in datasets)
            total_leads = sum(stats[f'{dataset}_leads'] for dataset in datasets)
            
            stats['total_patients'] = total_patients
            stats['total_records'] = total_records
            stats['total_leads'] = total_leads
            
            cur.close()
            return stats
            
        except Exception as e:
            logger.error(f"Ошибка получения статистики: {e}")
            return None
        finally:
            self.close()
    
    def close(self):
        """Закрытие соединения с БД"""
        if self.conn:
            self.conn.close()
            self.conn = None

def main():
    parser = argparse.ArgumentParser(description='Simple ECG Database Management System')
    parser.add_argument('--setup', action='store_true', help='Full database setup')
    parser.add_argument('--load', action='store_true', help='Load all datasets')
    parser.add_argument('--load-ptb-diagnostic', action='store_true', help='Load PTB Diagnostic dataset')
    parser.add_argument('--load-ptb-xl', action='store_true', help='Load PTB-XL dataset')
    parser.add_argument('--load-st-petersburg', action='store_true', help='Load St Petersburg dataset')
    parser.add_argument('--load-arrhythmia', action='store_true', help='Load Arrhythmia dataset')
    parser.add_argument('--load-lobachevsky', action='store_true', help='Load Lobachevsky dataset')
    parser.add_argument('--sample-size', type=int, default=50, help='Sample size for large datasets')
    parser.add_argument('--stats', action='store_true', help='Show database statistics')
    
    args = parser.parse_args()
    
    system = ECGSimpleDatabase()
    
    if args.setup:
        print("=== ПОЛНАЯ УСТАНОВКА БАЗЫ ДАННЫХ ===")
        if system.test_connection() and system.create_database() and system.initialize_schema():
            print("УСТАНОВКА ЗАВЕРШЕНА УСПЕШНО!")
        else:
            print("ОШИБКА УСТАНОВКИ!")
            return
    
    if args.load:
        print("=== ЗАГРУЗКА ВСЕХ ДАТАСЕТОВ ===")
        total_records = system.load_all_datasets(args.sample_size)
        print(f"Всего загружено записей: {total_records}")
    
    if args.stats:
        print("=== СТАТИСТИКА БАЗЫ ДАННЫХ ===")
        stats = system.get_database_stats()
        if stats:
            print(f"Всего пациентов: {stats['total_patients']}")
            print(f"Всего записей ЭКГ: {stats['total_records']}")
            print(f"Всего отведений: {stats['total_leads']}")
            print("\nДетальная статистика по датасетам:")
            datasets = ['ptb_diagnostic', 'ptb_xl', 'st_petersburg', 'arrhythmia', 'lobachevsky']
            for dataset in datasets:
                print(f"  {dataset}:")
                print(f"    Пациентов: {stats[f'{dataset}_patients']}")
                print(f"    Записей ЭКГ: {stats[f'{dataset}_records']}")
                print(f"    Отведений: {stats[f'{dataset}_leads']}")
                print(f"    Уникальных отведений: {stats[f'{dataset}_unique_leads']}")
        else:
            print("Не удалось получить статистику")
    
    if not any(vars(args).values()):
        print("\nSimple ECG Database Management System")
        print("\nИспользование:")
        print("  python ecg_simple_database.py --setup --load --stats")
        print("  python ecg_simple_database.py --load-ptb-xl --sample-size 10")
        print("  python ecg_simple_database.py --stats")

if __name__ == "__main__":
    main()