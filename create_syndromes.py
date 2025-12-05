# ecg_ptbxl_report_processing_clean.py
import psycopg2
import logging
import re
import json
from psycopg2.extras import execute_batch

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class PTBXLReportProcessorClean:
    def __init__(self):
        self.db_config = {
            'host': 'localhost',
            'database': 'ecg_records',
            'user': 'postgres',
            'password': '12345678',
            'port': 5432
        }
        self.conn = None
        
        # Полный словарь для нормализации диагнозов
        self.diagnosis_mapping = {
            # Нормальные ритмы
            'sinusrhythmus': 'Normal ECG',
            'sinus rhythm': 'Normal ECG',
            'normal ecg': 'Normal ECG',
            'normales ekg': 'Normal ECG',
            
            # Инфаркты и ишемия
            'myocardial infarction': 'Myocardial infarction',
            'st/t abnormality': 'ST/T abnormality (ischemic pattern)',
            'st/t change': 'ST/T abnormality (ischemic pattern)',
            'st/t-wave abnormality': 'ST/T abnormality (ischemic pattern)',
            'ischemia': 'Ischemia',
            'ischemic': 'Ischemia',
            
            # Блокады ножек пучка Гиса
            'left bundle branch block': 'Left bundle branch block',
            'right bundle branch block': 'Right bundle branch block',
            'intraventricular conduction disturbance': 'Intraventricular conduction disturbance',
            'ivcd': 'Intraventricular conduction disturbance',
            
            # Аритмии
            'atrial fibrillation': 'Atrial fibrillation',
            'atrial flutter': 'Atrial flutter',
            'premature atrial contraction': 'Premature atrial contraction',
            'premature ventricular contraction': 'Premature ventricular contraction',
            'bradycardia': 'Bradycardia',
            'tachycardia': 'Tachycardia',
            
            # Гипертрофии
            'left ventricular hypertrophy': 'Left ventricular hypertrophy',
            'right ventricular hypertrophy': 'Right ventricular hypertrophy',
            
            # Прочие состояния
            'hypertension': 'Hypertension (ECG signs)',
            'hyperkalemia': 'Hyperkalemia (ECG signs)',
            'low qrs voltage': 'Low QRS voltage',
            'atrial abnormality': 'Atrial abnormality',
            'atrial enlargement': 'Atrial abnormality',
        }

    def connect_db(self):
        """Подключение к базе данных"""
        try:
            self.conn = psycopg2.connect(**self.db_config)
            return True
        except Exception as e:
            logger.error(f"Ошибка подключения к БД: {e}")
            return False

    def clear_existing_diagnoses(self):
        """Очистка существующих диагнозов в столбцах diagnosis_1, 2, 3"""
        if not self.connect_db():
            return False
        
        try:
            cur = self.conn.cursor()
            
            # Очищаем все три столбца диагнозов
            cur.execute("""
                UPDATE ptb_xl_patients 
                SET diagnosis_1 = NULL, diagnosis_2 = NULL, diagnosis_3 = NULL
            """)
            
            cleared_count = cur.rowcount
            self.conn.commit()
            cur.close()
            
            logger.info(f"Очищены диагнозы у {cleared_count} пациентов PTB-XL")
            return True
            
        except Exception as e:
            logger.error(f"Ошибка очистки диагнозов: {e}")
            if self.conn:
                self.conn.rollback()
            return False

    def extract_diagnoses_from_report(self, report_text):
        """Извлечение и нормализация диагнозов из текста report"""
        if not report_text:
            return []
        
        # Приводим к нижнему регистру для поиска
        text_lower = report_text.lower()
        
        found_diagnoses = []
        
        # Ищем все возможные диагнозы из словаря
        for diagnosis_key, diagnosis_normalized in self.diagnosis_mapping.items():
            # Используем word boundaries для точного поиска
            pattern = r'\b' + re.escape(diagnosis_key) + r'\b'
            if re.search(pattern, text_lower):
                if diagnosis_normalized not in found_diagnoses:
                    found_diagnoses.append(diagnosis_normalized)
        
        # Убираем дубликаты и возвращаем
        return list(dict.fromkeys(found_diagnoses))

    def process_ptbxl_reports_clean(self):
        """Обработка всех reports в PTB-XL и запись ТОЛЬКО извлеченных диагнозов"""
        if not self.connect_db():
            return 0
        
        try:
            cur = self.conn.cursor()
            
            # Получаем всех пациентов PTB-XL с report
            cur.execute("""
                SELECT id, report
                FROM ptb_xl_patients 
                WHERE report IS NOT NULL AND report != ''
            """)
            
            patients = cur.fetchall()
            total_patients = len(patients)
            processed_count = 0
            
            logger.info(f"Начинаем обработку PTB-XL reports. Пациентов: {total_patients}")
            
            for patient_id, report_text in patients:
                try:
                    # Извлекаем диагнозы из report
                    extracted_diagnoses = self.extract_diagnoses_from_report(report_text)
                    
                    if not extracted_diagnoses:
                        # Если диагнозы не найдены, оставляем NULL
                        continue
                    
                    # Ограничиваем максимум 3 диагноза
                    diagnoses_to_store = extracted_diagnoses[:3]
                    
                    # Дополняем до 3 элементов NULL если нужно
                    while len(diagnoses_to_store) < 3:
                        diagnoses_to_store.append(None)
                    
                    # Обновляем запись - записываем ТОЛЬКО извлеченные диагнозы
                    cur.execute("""
                        UPDATE ptb_xl_patients 
                        SET diagnosis_1 = %s, diagnosis_2 = %s, diagnosis_3 = %s 
                        WHERE id = %s
                    """, (
                        diagnoses_to_store[0],
                        diagnoses_to_store[1],
                        diagnoses_to_store[2],
                        patient_id
                    ))
                    
                    processed_count += 1
                    
                    if processed_count % 50 == 0:
                        logger.info(f"Обработано {processed_count}/{total_patients} пациентов")
                        
                    # Логируем первые 5 примеров для отладки
                    if processed_count <= 5:
                        logger.info(f"Пример обработки пациента {patient_id}:")
                        logger.info(f"  Report: {report_text}")
                        logger.info(f"  Извлеченные диагнозы: {extracted_diagnoses}")
                        logger.info(f"  Записанные диагнозы: {[d for d in diagnoses_to_store if d]}")
                        
                except Exception as e:
                    logger.error(f"Ошибка обработки пациента {patient_id}: {e}")
                    continue
            
            self.conn.commit()
            cur.close()
            
            logger.info(f"Обработка PTB-XL reports завершена. Обновлено: {processed_count}/{total_patients}")
            return processed_count
            
        except Exception as e:
            logger.error(f"Ошибка обработки PTB-XL reports: {e}")
            if self.conn:
                self.conn.rollback()
            return 0

    def get_diagnosis_statistics(self):
        """Статистика по извлеченным диагнозам"""
        if not self.connect_db():
            return None
        
        try:
            cur = self.conn.cursor()
            
            # Статистика по частоте диагнозов
            cur.execute("""
                SELECT diagnosis, COUNT(*) as count
                FROM (
                    SELECT diagnosis_1 as diagnosis FROM ptb_xl_patients WHERE diagnosis_1 IS NOT NULL
                    UNION ALL
                    SELECT diagnosis_2 as diagnosis FROM ptb_xl_patients WHERE diagnosis_2 IS NOT NULL
                    UNION ALL
                    SELECT diagnosis_3 as diagnosis FROM ptb_xl_patients WHERE diagnosis_3 IS NOT NULL
                ) all_diagnoses
                GROUP BY diagnosis
                ORDER BY count DESC
            """)
            
            stats = cur.fetchall()
            
            cur.close()
            return stats
            
        except Exception as e:
            logger.error(f"Ошибка получения статистики: {e}")
            return None

    def verify_processing(self, sample_size=10):
        """Проверка результатов обработки"""
        if not self.connect_db():
            return
        
        try:
            cur = self.conn.cursor()
            
            print("\n=== ПРОВЕРКА РЕЗУЛЬТАТОВ ОБРАБОТКИ PTB-XL ===")
            
            cur.execute("""
                SELECT id, report, diagnosis_1, diagnosis_2, diagnosis_3 
                FROM ptb_xl_patients 
                WHERE diagnosis_1 IS NOT NULL 
                ORDER BY id 
                LIMIT %s
            """, (sample_size,))
            
            patients = cur.fetchall()
            
            print(f"Найдено пациентов с диагнозами: {len(patients)}")
            
            for patient_id, report, d1, d2, d3 in patients:
                print(f"\nПациент ID: {patient_id}")
                print(f"Report: {report}")
                print(f"Diagnosis 1: {d1}")
                print(f"Diagnosis 2: {d2}")
                print(f"Diagnosis 3: {d3}")
                
                # Показываем какие диагнозы были извлечены
                extracted = self.extract_diagnoses_from_report(report)
                print(f"Извлечено из report: {extracted}")
                print("-" * 60)
            
            cur.close()
            
        except Exception as e:
            logger.error(f"Ошибка проверки: {e}")
        finally:
            self.close()

    def get_processing_summary(self):
        """Сводка по обработке"""
        if not self.connect_db():
            return None
        
        try:
            cur = self.conn.cursor()
            
            # Общее количество пациентов
            cur.execute("SELECT COUNT(*) FROM ptb_xl_patients")
            total_patients = cur.fetchone()[0]
            
            # Пациенты с reports
            cur.execute("SELECT COUNT(*) FROM ptb_xl_patients WHERE report IS NOT NULL AND report != ''")
            patients_with_reports = cur.fetchone()[0]
            
            # Пациенты с диагнозами после обработки
            cur.execute("SELECT COUNT(*) FROM ptb_xl_patients WHERE diagnosis_1 IS NOT NULL")
            patients_with_diagnoses = cur.fetchone()[0]
            
            cur.close()
            
            return {
                'total_patients': total_patients,
                'patients_with_reports': patients_with_reports,
                'patients_with_diagnoses': patients_with_diagnoses,
                'coverage': f"{(patients_with_diagnoses / patients_with_reports * 100):.1f}%" if patients_with_reports > 0 else "0%"
            }
            
        except Exception as e:
            logger.error(f"Ошибка получения сводки: {e}")
            return None

    def process_all_clean(self):
        """Полная очистка и обработка PTB-XL данных"""
        print("=== ПОЛНАЯ ОЧИСТКА И ПЕРЕЗАПИСЬ ДИАГНОЗОВ PTB-XL ===")
        
        # 1. Очищаем существующие диагнозы
        print("1. Очистка существующих диагнозов...")
        if not self.clear_existing_diagnoses():
            print("Ошибка при очистке диагнозов!")
            return 0
        
        # 2. Обрабатываем reports и записываем новые диагнозы
        print("2. Извлечение диагнозов из reports...")
        processed_count = self.process_ptbxl_reports_clean()
        
        # 3. Статистика
        print("3. Сбор статистики...")
        stats = self.get_diagnosis_statistics()
        summary = self.get_processing_summary()
        
        print(f"\n=== ОБРАБОТКА ЗАВЕРШЕНА ===")
        
        if summary:
            print(f"Общая статистика:")
            print(f"  Всего пациентов: {summary['total_patients']}")
            print(f"  Пациентов с reports: {summary['patients_with_reports']}")
            print(f"  Пациентов с диагнозами после обработки: {summary['patients_with_diagnoses']}")
            print(f"  Покрытие: {summary['coverage']}")
        
        if stats:
            print(f"\nТоп-15 диагнозов:")
            for i, (diagnosis, count) in enumerate(stats[:15], 1):
                print(f"  {i:2d}. {diagnosis}: {count}")
        
        # 4. Примеры
        print("\nПримеры обработанных данных:")
        self.verify_processing(5)
        
        return processed_count

    def close(self):
        """Закрытие соединения с БД"""
        if self.conn:
            self.conn.close()
            self.conn = None

def main():
    """Основная функция обработки PTB-XL"""
    processor = PTBXLReportProcessorClean()
    processor.process_all_clean()
    processor.close()

if __name__ == "__main__":
    main()