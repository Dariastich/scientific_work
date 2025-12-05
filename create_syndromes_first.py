# ecg_unified_diagnosis_system.py
import psycopg2
import logging
import pandas as pd
from psycopg2.extras import execute_batch
import re

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class ECGUnifiedDiagnosisSystem:
    def __init__(self):
        self.db_config = {
            'host': 'localhost',
            'database': 'ecg_records',
            'user': 'postgres',
            'password': '12345678',
            'port': 5432
        }
        self.conn = None
        
        # Полный словарь унифицированных диагнозов
        self.unified_diagnoses = [
            # Формат: [Унифицированное название, Код SNOMED, Английское название, Русское название]
            ["1AVB", "270492004", "1 degree atrioventricular block", "Атриовентрикулярная блокада I степени"],
            ["2AVB", "195042002", "2 degree atrioventricular block", "Атриовентрикулярная блокада II степени"],
            ["2AVB1", "54016002", "2 degree atrioventricular block(Type one)", "Атриовентрикулярная блокада II степени (тип I, Венькебаха)"],
            ["2AVB2", "28189009", "2 degree atrioventricular block(Type two)", "Атриовентрикулярная блокада II степени (тип II, Мобитц)"],
            ["3AVB", "27885002", "3 degree atrioventricular block", "Атриовентрикулярная блокада III степени (полная)"],
            ["AMI", "57054005", "Acute myocardial infarction", "Острый инфаркт миокарда"],
            ["AFIB", "49436004", "Atrial Fibrillation", "Фибрилляция предсердий"],
            ["AF", "164890007", "Atrial Flutter", "Трепетание предсердий"],
            ["AT", "713422000", "Atrial Tachycardia", "Предсердная тахикардия"],
            ["ATRIAL", "370310009", "Atrial abnormality", "Аномалия предсердия"],
            ["AVNRT", "233896004", "Atrioventricular Node Reentrant Tachycardia", "Атриовентрикулярная узловая реципрокная тахикардия (АВУРТ)"],
            ["AVRT", "233897008", "Atrioventricular Reentrant Tachycardia", "Атриовентрикулярная реципрокная тахикардия (АВРТ)"],
            ["AVB", "233917008", "Atrioventricular block", "Атриовентрикулярная блокада"],
            ["ALS", "39732003", "Axis left shift", "Отклонение электрической оси сердца влево"],
            ["ARS", "47665007", "Axis right shift", "Отклонение электрической оси сердца вправо"],
            ["BBB", "6374002", "Bundle branch block", "Блокада ножек пучка Гиса"],
            ["CHF", "84114007", "Cardiomyopathy / Heart failure", "Кардиомиопатия / Сердечная недостаточность"],
            ["CADH", "53741008", "Coronary artery disease with hypertension", "Ишемическая болезнь сердца с гипертонией"],
            ["ERV", "428417006", "Early repolarization of the ventricles", "Синдром ранней реполяризации желудочков"],
            ["HYPERK", "14140009", "Hyperkalemia (ECG signs)", "Гиперкалиемия (ЭКГ-признаки)"],
            ["HYP", "38341003", "Hypertension (ECG signs)", "Артериальная гипертензия (ЭКГ-признаки)"],
            ["IDC", "698252002", "Interior differences conduction", "Нарушение внутрисердечной проводимости"],
            ["IVCD", "251166008", "Intraventricular conduction disturbance", "Нарушение внутрижелудочковой проводимости"],
            ["ISR", "427419006", "Irregular sinus rhythm", "Нерегулярный синусовый ритм"],
            ["LVH", "164873001", "Left ventricular hypertrophy", "Гипертрофия левого желудочка"],
            ["LOWQRS", "251176006", "Low QRS voltage", "Низковольтный комплекс QRS"],
            ["MSC", "74964007", "Miscellaneous", "Разное - буквально медицинский термин"],
            ["MH", "55827005", "Myocardial hypertrophy", "Гипертрофия миокарда"],
            ["MI", "22298006", "Myocardial infarction", "Инфаркт миокарда"],
            ["MIBW", "164865005", "Myocardial infgraction in the front wall", "Инфаркт миокарда передней стенки"],
            ["MYO", "95844007", "Myocarditis", "Миокардит"],
            ["PWC", "164912004", "P wave Change", "Изменения зубца P"],
            ["PRIE", "164947007", "PR interval extension", "Удлинение интервала PR"],
            ["APB", "284470004", "Premature atrial contraction", "Преждевременное сокращение предсердий"],
            ["PVC", "17338001", "Premature ventricular contraction", "Преждевременное сокращение желудочков"],
            ["PMI", "399211009", "Prior myocardial infarction", "Перенесённый инфаркт миокарда"],
            ["QTIE", "111975006", "QT interval extension", "Удлинение интервала QT"],
            ["RBBB", "59118001", "Right bundle branch block", "Блокада правой ножки пучка Гиса"],
            ["RVH", "28544002", "Right ventricular hypertrophy", "Гипертрофия правого желудочка"],
            ["STDD", "429622005", "ST drop down", "Депрессия сегмента ST"],
            ["STE", "164930006", "ST extension", "Элевация (подъём) сегмента ST"],
            ["STTC", "164931005", "ST-T Change", "Изменения ST/T (ишемический тип)"],
            ["SB", "426177001", "Sinus Bradycardia", "Синусовая брадикардия"],
            ["SA", "427393009", "Sinus Irregularity", "Нерегулярный синусовый ритм"],
            ["SR", "426783006", "Sinus Rhythm", "Синусовый ритм"],
            ["ST", "11092001", "Sinus Tachycardia", "Синусовая тахикардия"],
            ["DYS", "698247007", "Sinus node dysfunction", "Дисфункция синусового узла"],
            ["SVT", "426761007", "Supraventricular Tachycardia", "Наджелудочковая тахикардия"],
            ["TWC", "164934002", "T wave Change", "Изменения зубца T"],
            ["TWO", "59931005", "T wave opposite", "Инверсия зубца T"],
            ["TIA", "266257000", "Transient ischemic attack (angina pectoris)", "Преходящая ишемическая атака (стенокардия)"],
            ["UW", "164937009", "U wave", "Зубец U"],
            ["VHD", "368009", "Valvular heart disease", "Поражение клапанов сердца"],
            ["WPW", "233821000", "WPW", "Синдром Вольфа–Паркинсона–Уайта (WPW)"],
            ["WAVN", "195101003", "Wandering in the atrioventricalualr node", "Блуждающий ритм из атриовентрикулярного соединения"],
            ["AQW", "164917005", "abnormal Q wave", "Патологический зубец Q"],
            ["ABI", "251173003", "atrial bigeminy", "Предсердная бигеминия"],
            ["CR", "251198002", "colockwise rotation", "Ротация сердца по часовой стрелке"],
            ["CCR", "251199005", "countercolockwise rotation", "Ротация сердца против часовой стрелки"],
            ["FQRS", "164942001", "fQRS Wave", "Фрагментированный комплекс QRS"],
            ["JEB", "426995002", "junctional escape beat", "Узловой (атриовентрикулярный) побеговый комплекс"],
            ["JPT", "251164006", "junctional premature beat", "Узловая экстрасистола"],
            ["LBBB", "164909002", "left front bundle branch block", "Блокада передней ветви левой ножки пучка Гиса"],
            ["LVQRSAL", "251146004", "lower voltage QRS in all lead", "Низковольтный QRS во всех отведениях"],
            ["LVQRSCL", "251148003", "lower voltage QRS in chest lead", "Низковольтный QRS в грудных отведениях"],
            ["LVQRSLL", "251147008", "lower voltage QRS in limb lead", "Низковольтный QRS в стандартных отведениях"],
            ["RAH", "446358003", "right atrial hypertrophy", "Гипертрофия правого предсердия"],
            ["VB", "11157007", "ventricular bigeminy", "Желудочковая бигеминия"],
            ["VEB", "75532003", "ventricular escape beat", "Желудочковый побеговый комплекс"],
            ["VET", "251180001", "ventricular escape trigeminy", "Желудочковая тригеминия"],
            ["VFW", "13640000", "ventricular fusion wave", "Слияние желудочковых комплексов (фузионный комплекс)"],
            ["VPE", "195060002", "ventricular preexcitation", "Преждевременное возбуждение желудочков"]
        ]

    def connect_db(self):
        """Подключение к базе данных"""
        try:
            self.conn = psycopg2.connect(**self.db_config)
            return True
        except Exception as e:
            logger.error(f"Ошибка подключения к БД: {e}")
            return False

    def close(self):
        """Закрытие соединения с БД"""
        if self.conn:
            self.conn.close()
            self.conn = None

    def create_unified_diagnosis_tables(self):
        """Создание единой системы таблиц для диагнозов"""
        if not self.connect_db():
            return False
        
        try:
            cur = self.conn.cursor()
            
            # 1. Таблица унифицированных диагнозов
            cur.execute("""
                CREATE TABLE IF NOT EXISTS unified_diagnoses (
                    id SERIAL PRIMARY KEY,
                    unified_code VARCHAR(20) UNIQUE NOT NULL,
                    snomed_code VARCHAR(20) NOT NULL,
                    english_name TEXT NOT NULL,
                    russian_name TEXT NOT NULL,
                    description TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # 2. Таблица маппинга оригинальных диагнозов на унифицированные
            cur.execute("""
                CREATE TABLE IF NOT EXISTS diagnosis_mapping (
                    id SERIAL PRIMARY KEY,
                    original_diagnosis TEXT NOT NULL,
                    unified_diagnosis_id INTEGER REFERENCES unified_diagnoses(id),
                    dataset_source VARCHAR(50), -- ptb_xl, arrhythmia, etc.
                    mapping_confidence DECIMAL(3,2) DEFAULT 1.0,
                    mapping_rules TEXT, -- правила маппинга
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # 3. Единая таблица диагнозов пациентов (для всех датасетов)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS patient_diagnoses (
                    id SERIAL PRIMARY KEY,
                    patient_source VARCHAR(100) NOT NULL, -- формат: dataset_patient_id (ptb_xl_123)
                    unified_diagnosis_id INTEGER REFERENCES unified_diagnoses(id),
                    diagnosis_order INTEGER NOT NULL, -- 1, 2, 3
                    original_diagnosis_text TEXT, -- оригинальный текст диагноза
                    confidence_score DECIMAL(3,2) DEFAULT 0.8,
                    dataset VARCHAR(50) NOT NULL, -- ptb_xl, arrhythmia, etc.
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Создаем индексы
            indexes = [
                "CREATE INDEX IF NOT EXISTS idx_unified_diagnoses_code ON unified_diagnoses(unified_code)",
                "CREATE INDEX IF NOT EXISTS idx_diagnosis_mapping_original ON diagnosis_mapping(original_diagnosis)",
                "CREATE INDEX IF NOT EXISTS idx_diagnosis_mapping_unified ON diagnosis_mapping(unified_diagnosis_id)",
                "CREATE INDEX IF NOT EXISTS idx_patient_diagnoses_patient ON patient_diagnoses(patient_source)",
                "CREATE INDEX IF NOT EXISTS idx_patient_diagnoses_unified ON patient_diagnoses(unified_diagnosis_id)",
                "CREATE INDEX IF NOT EXISTS idx_patient_diagnoses_dataset ON patient_diagnoses(dataset)"
            ]
            
            for index_sql in indexes:
                cur.execute(index_sql)
            
            self.conn.commit()
            cur.close()
            
            logger.info("Единая система таблиц диагнозов создана")
            return True
            
        except Exception as e:
            logger.error(f"Ошибка создания таблиц: {e}")
            if self.conn:
                self.conn.rollback()
            return False

    def populate_unified_diagnoses(self):
        """Заполнение таблицы унифицированных диагнозов"""
        if not self.connect_db():
            return False
        
        try:
            cur = self.conn.cursor()
            
            # Очищаем и заполняем таблицу
            cur.execute("TRUNCATE TABLE unified_diagnoses RESTART IDENTITY")
            
            insert_sql = """
                INSERT INTO unified_diagnoses 
                (unified_code, snomed_code, english_name, russian_name)
                VALUES (%s, %s, %s, %s)
            """
            
            for code_data in self.unified_diagnoses:
                cur.execute(insert_sql, code_data)
            
            self.conn.commit()
            cur.close()
            
            logger.info(f"Таблица унифицированных диагнозов заполнена: {len(self.unified_diagnoses)} записей")
            return True
            
        except Exception as e:
            logger.error(f"Ошибка заполнения унифицированных диагнозов: {e}")
            if self.conn:
                self.conn.rollback()
            return False

    def create_diagnosis_mapping_rules(self):
        """Создание правил маппинга для всех датасетов"""
        if not self.connect_db():
            return False
        
        try:
            cur = self.conn.cursor()
            
            # Правила маппинга для разных датасетов
            mapping_rules = [
                # PTB-XL (немецкие диагнозы)
                ("sinusrhythmus normales ekg", "SR", "ptb_xl"),
                ("sinusrhythmus", "SR", "ptb_xl"),
                ("normales ekg", "SR", "ptb_xl"),
                ("sinusbradykardie", "SB", "ptb_xl"),
                ("sinus arrhythmie", "SR", "ptb_xl"),
                ("vorhofflimmern", "AFIB", "ptb_xl"),
                ("tachykardes vorhofflimmern", "AFIB", "ptb_xl"),
                ("infarkt", "MI", "ptb_xl"),
                ("inferiorer infarkt", "MI", "ptb_xl"),
                ("hemiblock", "LBBB", "ptb_xl"),
                ("linksposteriorer hemiblock", "LBBB", "ptb_xl"),
                ("qrs(t) abnormal", "STTC", "ptb_xl"),
                ("p-verbreiterung", "PWC", "ptb_xl"),
                
                # Английские диагнозы (общие для всех датасетов)
                ("normal ecg", "SR", "all"),
                ("sinus rhythm", "SR", "all"),
                ("myocardial infarction", "MI", "all"),
                ("atrial fibrillation", "AFIB", "all"),
                ("atrial flutter", "AF", "all"),
                ("left bundle branch block", "LBBB", "all"),
                ("right bundle branch block", "RBBB", "all"),
                ("bradycardia", "SB", "all"),
                ("tachycardia", "ST", "all"),
                ("st/t abnormality", "STTC", "all"),
                ("st/t change", "STTC", "all"),
                ("left ventricular hypertrophy", "LVH", "all"),
                ("right ventricular hypertrophy", "RVH", "all"),
                ("hypertension", "HYP", "all"),
                ("hyperkalemia", "HYPERK", "all"),
                ("low qrs voltage", "LOWQRS", "all"),
                ("atrial abnormality", "ATRIAL", "all"),
                ("premature atrial contraction", "APB", "all"),
                ("premature ventricular contraction", "PVC", "all"),
                
                # Arrhythmia dataset specific
                ("Dx: Normal ECG", "SR", "arrhythmia"),
                ("Dx: Myocardial Infarction", "MI", "arrhythmia"),
                ("Dx: Atrial Fibrillation", "AFIB", "arrhythmia"),
                
                # PTB Diagnostic specific
                ("Additional diagnoses: Myocardial infarction", "MI", "ptb_diagnostic"),
            ]
            
            # Получаем ID унифицированных диагнозов
            cur.execute("SELECT id, unified_code FROM unified_diagnoses")
            diagnosis_ids = {row[1]: row[0] for row in cur.fetchall()}
            
            # Вставляем правила маппинга
            insert_sql = """
                INSERT INTO diagnosis_mapping 
                (original_diagnosis, unified_diagnosis_id, dataset_source, mapping_rules)
                VALUES (%s, %s, %s, %s)
            """
            
            for original_text, unified_code, dataset in mapping_rules:
                if unified_code in diagnosis_ids:
                    cur.execute(insert_sql, (
                        original_text.lower(),
                        diagnosis_ids[unified_code],
                        dataset,
                        f"auto-mapped: {original_text} -> {unified_code}"
                    ))
            
            self.conn.commit()
            cur.close()
            
            logger.info(f"Создано правил маппинга: {len(mapping_rules)}")
            return True
            
        except Exception as e:
            logger.error(f"Ошибка создания правил маппинга: {e}")
            if self.conn:
                self.conn.rollback()
            return False

    def map_all_existing_diagnoses(self):
        """Маппинг всех существующих диагнозов на унифицированные коды"""
        if not self.connect_db():
            return 0
        
        try:
            cur = self.conn.cursor()
            
            datasets = ['ptb_diagnostic', 'ptb_xl', 'st_petersburg', 'arrhythmia', 'lobachevsky']
            total_mapped = 0
            
            # Очищаем предыдущие маппинги
            cur.execute("TRUNCATE TABLE patient_diagnoses")
            
            for dataset in datasets:
                logger.info(f"Обрабатываем датасет: {dataset}")
                
                # Получаем всех пациентов с диагнозами
                cur.execute(f"""
                    SELECT id, patient_id, diagnosis_1, diagnosis_2, diagnosis_3 
                    FROM {dataset}_patients 
                    WHERE diagnosis_1 IS NOT NULL OR diagnosis_2 IS NOT NULL OR diagnosis_3 IS NOT NULL
                """)
                
                patients = cur.fetchall()
                
                for db_id, patient_id, d1, d2, d3 in patients:
                    patient_source = f"{dataset}_{patient_id}"
                    diagnoses = [(d1, 1), (d2, 2), (d3, 3)]
                    
                    for diagnosis_text, diagnosis_order in diagnoses:
                        if not diagnosis_text:
                            continue
                            
                        # Ищем маппинг в таблице правил
                        cur.execute("""
                            SELECT ud.id, dm.mapping_confidence 
                            FROM diagnosis_mapping dm
                            JOIN unified_diagnoses ud ON dm.unified_diagnosis_id = ud.id
                            WHERE dm.original_diagnosis = %s 
                            AND (dm.dataset_source = %s OR dm.dataset_source = 'all')
                            ORDER BY dm.mapping_confidence DESC
                            LIMIT 1
                        """, (diagnosis_text.lower(), dataset))
                        
                        mapping_result = cur.fetchone()
                        
                        if mapping_result:
                            unified_id, confidence = mapping_result
                            
                            # Вставляем в единую таблицу диагнозов
                            cur.execute("""
                                INSERT INTO patient_diagnoses 
                                (patient_source, unified_diagnosis_id, diagnosis_order, 
                                 original_diagnosis_text, confidence_score, dataset)
                                VALUES (%s, %s, %s, %s, %s, %s)
                            """, (
                                patient_source,
                                unified_id,
                                diagnosis_order,
                                diagnosis_text,
                                confidence,
                                dataset
                            ))
                            
                            total_mapped += 1
            
            self.conn.commit()
            
            # Статистика по датасетам
            cur.execute("""
                SELECT dataset, COUNT(*) 
                FROM patient_diagnoses 
                GROUP BY dataset
            """)
            dataset_stats = cur.fetchall()
            
            logger.info(f"Всего сопоставлено диагнозов: {total_mapped}")
            for dataset, count in dataset_stats:
                logger.info(f"  {dataset}: {count} диагнозов")
            
            cur.close()
            return total_mapped
            
        except Exception as e:
            logger.error(f"Ошибка маппинга диагнозов: {e}")
            if self.conn:
                self.conn.rollback()
            return 0

    def get_unified_diagnosis_statistics(self):
        """Статистика по унифицированным диагнозам"""
        if not self.connect_db():
            return None
        
        try:
            cur = self.conn.cursor()
            
            # Топ-20 самых частых диагнозов
            cur.execute("""
                SELECT ud.unified_code, ud.english_name, COUNT(*) as patient_count
                FROM patient_diagnoses pd
                JOIN unified_diagnoses ud ON pd.unified_diagnosis_id = ud.id
                GROUP BY ud.id, ud.unified_code, ud.english_name
                ORDER BY patient_count DESC
                LIMIT 20
            """)
            
            stats = cur.fetchall()
            
            # Общая статистика
            cur.execute("SELECT COUNT(DISTINCT patient_source) FROM patient_diagnoses")
            total_patients = cur.fetchone()[0]
            
            cur.execute("SELECT COUNT(*) FROM patient_diagnoses")
            total_diagnoses = cur.fetchone()[0]
            
            cur.close()
            
            return {
                'total_patients': total_patients,
                'total_diagnoses': total_diagnoses,
                'top_diagnoses': stats
            }
            
        except Exception as e:
            logger.error(f"Ошибка получения статистики: {e}")
            return None

    def setup_complete_unified_system(self):
        """Полная настройка единой системы диагнозов"""
        print("=== НАСТРОЙКА ЕДИНОЙ СИСТЕМЫ ДИАГНОЗОВ ===")
        
        steps = [
            ("Создание единой системы таблиц", self.create_unified_diagnosis_tables),
            ("Заполнение унифицированных диагнозов", self.populate_unified_diagnoses),
            ("Создание правил маппинга", self.create_diagnosis_mapping_rules),
            ("Маппинг существующих диагнозов", self.map_all_existing_diagnoses)
        ]
        
        for step_name, step_function in steps:
            print(f"\n{step_name}...")
            if not step_function():
                print(f"❌ Ошибка на шаге: {step_name}")
                return False
            print(f"✅ {step_name} завершено")
        
        # Статистика
        stats = self.get_unified_diagnosis_statistics()
        if stats:
            print(f"\n=== СТАТИСТИКА ЕДИНОЙ СИСТЕМЫ ===")
            print(f"Всего пациентов с диагнозами: {stats['total_patients']}")
            print(f"Всего диагнозов: {stats['total_diagnoses']}")
            print(f"\nТОП-10 ДИАГНОЗОВ:")
            for i, (code, name, count) in enumerate(stats['top_diagnoses'][:10], 1):
                print(f"  {i:2d}. {code}: {name} - {count} пациентов")
        
        print(f"\n🎉 Единая система диагнозов успешно настроена!")
        return True

def main():
    """Основная функция настройки единой системы"""
    system = ECGUnifiedDiagnosisSystem()
    
    if system.setup_complete_unified_system():
        print("\nТеперь доступны:")
        print("  - Единая таблица диагнозов (unified_diagnoses)")
        print("  - Правила маппинга (diagnosis_mapping)") 
        print("  - Единая таблица диагнозов пациентов (patient_diagnoses)")
        print("\nПример запроса:")
        print("  SELECT * FROM patient_diagnoses WHERE unified_diagnosis_id = (SELECT id FROM unified_diagnoses WHERE unified_code = 'SR')")
    else:
        print("\n❌ Настройка системы завершилась с ошибками")
    
    system.close()

if __name__ == "__main__":
    main()