# ecg_ptbxl_german_fix.py
import psycopg2
import logging
import re

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class PTBXLGermanProcessor:
    def __init__(self):
        self.db_config = {
            'host': 'localhost',
            'database': 'ecg_records',
            'user': 'postgres',
            'password': '12345678',
            'port': 5432
        }
        self.conn = None
        
        # Словарь для перевода немецких терминов на английские диагнозы
        self.german_to_diagnosis = {
            # Нормальные ритмы
            'sinusrhythmus': 'Normal ECG',
            'sinus rhythmus': 'Normal ECG',
            'normales ekg': 'Normal ECG',
            'sinusbradykardie': 'Bradycardia',
            'sinus arrhythmie': 'Normal ECG',  # Синусовая аритмия обычно норма
            'regelrechter sinusrhythmus': 'Normal ECG',
            
            # Аритмии
            'vorhofflimmern': 'Atrial fibrillation',
            'tachykardes vorhofflimmern': 'Atrial fibrillation',
            'flimmern': 'Atrial fibrillation',
            'flattern': 'Atrial flutter',
            'bradykardie': 'Bradycardia',
            'tachykardie': 'Tachycardia',
            'arrhythmie': 'Atrial fibrillation',
            
            # Инфаркты
            'infarkt': 'Myocardial infarction',
            'herzinfarkt': 'Myocardial infarction',
            'myokardinfarkt': 'Myocardial infarction',
            'vorderwandinfarkt': 'Myocardial infarction',
            'hinterwandinfarkt': 'Myocardial infarction',
            'inferiorer infarkt': 'Myocardial infarction',
            'anteriore infarkt': 'Myocardial infarction',
            
            # Блокады
            'hemiblock': 'Left bundle branch block',
            'linksposteriorer hemiblock': 'Left bundle branch block',
            'linksanteriorer hemiblock': 'Left bundle branch block',
            'schenkelblock': 'Left bundle branch block',
            'rechtsschenkelblock': 'Right bundle branch block',
            'linksschenkelblock': 'Left bundle branch block',
            'bifaszikulärer block': 'Intraventricular conduction disturbance',
            
            # ST/T изменения
            'st-hebung': 'ST/T abnormality (ischemic pattern)',
            'st-senkung': 'ST/T abnormality (ischemic pattern)',
            'st-strecken': 'ST/T abnormality (ischemic pattern)',
            't-negativierung': 'ST/T abnormality (ischemic pattern)',
            't-wellen': 'ST/T abnormality (ischemic pattern)',
            'qrs(t) abnormal': 'ST/T abnormality (ischemic pattern)',
            
            # Гипертрофии
            'hypertrophie': 'Left ventricular hypertrophy',
            'linkshypertrophie': 'Left ventricular hypertrophy',
            'rechtshypertrophie': 'Right ventricular hypertrophy',
            'ventrikelhypertrophie': 'Left ventricular hypertrophy',
            
            # Другие состояния
            'überdrehter linkstyp': 'Left ventricular hypertrophy',
            'rechtstyp': 'Normal ECG',  # Обычно нормальный вариант
            'p-verbreiterung': 'Atrial abnormality',
            'low voltage': 'Low QRS voltage',
            'niedrigvoltage': 'Low QRS voltage'
        }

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

    def extract_german_diagnoses(self, report_text):
        """Извлечение диагнозов из немецкого текста"""
        if not report_text:
            return []
        
        text_lower = report_text.lower()
        found_diagnoses = []
        
        # Ищем все немецкие термины в тексте
        for german_term, english_diagnosis in self.german_to_diagnosis.items():
            if german_term in text_lower:
                if english_diagnosis not in found_diagnoses:
                    found_diagnoses.append(english_diagnosis)
        
        # Специальные правила для комбинаций
        if 'sinusrhythmus' in text_lower and 'normales ekg' in text_lower:
            if 'Normal ECG' not in found_diagnoses:
                found_diagnoses.append('Normal ECG')
        
        # Убираем дубликаты
        return list(dict.fromkeys(found_diagnoses))

    def clear_and_process_german_reports(self):
        """Очистка и обработка немецких reports"""
        if not self.connect_db():
            return 0
        
        try:
            cur = self.conn.cursor()
            
            print("=== ОБРАБОТКА НЕМЕЦКИХ REPORTS ===")
            
            # 1. Очищаем старые диагнозы
            cur.execute("UPDATE ptb_xl_patients SET diagnosis_1 = NULL, diagnosis_2 = NULL, diagnosis_3 = NULL")
            print("Старые диагнозы очищены")
            
            # 2. Получаем всех пациентов с reports
            cur.execute("SELECT id, report FROM ptb_xl_patients WHERE report IS NOT NULL AND report != ''")
            patients = cur.fetchall()
            
            processed_count = 0
            success_count = 0
            
            print(f"Найдено пациентов с reports: {len(patients)}")
            
            for patient_id, report in patients:
                try:
                    # Извлекаем диагнозы из немецкого текста
                    diagnoses = self.extract_german_diagnoses(report)
                    
                    # Ограничиваем 3 диагнозами
                    diagnoses_to_store = diagnoses[:3]
                    
                    # Дополняем до 3 элементов NULL если нужно
                    while len(diagnoses_to_store) < 3:
                        diagnoses_to_store.append(None)
                    
                    # Обновляем запись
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
                    if diagnoses_to_store[0] is not None:
                        success_count += 1
                    
                    # Логируем первые 10 примеров
                    if processed_count <= 10:
                        print(f"\nПример {processed_count}:")
                        print(f"  ID: {patient_id}")
                        print(f"  German Report: {report}")
                        print(f"  English Diagnoses: {[d for d in diagnoses_to_store if d]}")
                        
                except Exception as e:
                    logger.error(f"Ошибка обработки пациента {patient_id}: {e}")
                    continue
            
            self.conn.commit()
            
            # 3. Статистика
            cur.execute("SELECT COUNT(*) FROM ptb_xl_patients WHERE diagnosis_1 IS NOT NULL")
            final_count = cur.fetchone()[0]
            
            print(f"\n=== РЕЗУЛЬТАТЫ ===")
            print(f"Обработано пациентов: {processed_count}")
            print(f"Успешно извлечены диагнозы: {success_count}")
            print(f"В базе с диагнозами: {final_count}")
            print(f"Успешность: {success_count/processed_count*100:.1f}%")
            
            # 4. Показываем топ диагнозов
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
                LIMIT 10
            """)
            
            top_diagnoses = cur.fetchall()
            
            print(f"\nТОП-10 ДИАГНОЗОВ:")
            for diagnosis, count in top_diagnoses:
                print(f"  {diagnosis}: {count}")
            
            cur.close()
            return success_count
            
        except Exception as e:
            logger.error(f"Ошибка обработки: {e}")
            if self.conn:
                self.conn.rollback()
            return 0
        finally:
            self.close()

    def verify_german_processing(self, sample_size=15):
        """Проверка результатов обработки немецких reports"""
        if not self.connect_db():
            return
        
        try:
            cur = self.conn.cursor()
            
            print(f"\n=== ПРОВЕРКА ОБРАБОТКИ ({sample_size} примеров) ===")
            
            cur.execute("""
                SELECT id, report, diagnosis_1, diagnosis_2, diagnosis_3 
                FROM ptb_xl_patients 
                WHERE diagnosis_1 IS NOT NULL 
                ORDER BY id 
                LIMIT %s
            """, (sample_size,))
            
            patients = cur.fetchall()
            
            for patient_id, report, d1, d2, d3 in patients:
                print(f"\nПациент ID: {patient_id}")
                print(f"German Report: {report}")
                print(f"Diagnosis 1: {d1}")
                print(f"Diagnosis 2: {d2}") 
                print(f"Diagnosis 3: {d3}")
                print("-" * 60)
            
            cur.close()
            
        except Exception as e:
            logger.error(f"Ошибка проверки: {e}")
        finally:
            self.close()

def main():
    """Основная функция обработки немецких reports"""
    processor = PTBXLGermanProcessor()
    
    # Выполняем обработку
    success_count = processor.clear_and_process_german_reports()
    
    # Показываем результаты
    if success_count > 0:
        processor.verify_german_processing(10)
    else:
        print("Диагнозы не были извлечены! Проверьте словарь перевода.")
    
    processor.close()

if __name__ == "__main__":
    main()