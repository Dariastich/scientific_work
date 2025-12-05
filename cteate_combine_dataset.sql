-- Создаем общую таблицу пациентов
CREATE TABLE public.all_patients AS
SELECT 
    id as old_id,
    patient_id,
    gender,
    age,
    diagnosis,
    created_at,
    diagnosis_1,
    diagnosis_2,
    diagnosis_3,
    diagnosis_id,
    'ptb_xl' as database_name
FROM public.ptb_xl_patients

UNION ALL

SELECT 
    id as old_id,
    patient_id,
    gender,
    age,
    diagnosis,
    created_at,
    diagnosis_1,
    diagnosis_2,
    diagnosis_3,
    diagnosis_id,
    'ptb_diagnostic' as database_name
FROM public.ptb_diagnostic_patients

UNION ALL

SELECT 
    id as old_id,
    patient_id,
    gender,
    age,
    diagnosis,
    created_at,
    diagnosis_1,
    diagnosis_2,
    diagnosis_3,
    diagnosis_id,
    'lobachevsky' as database_name
FROM public.lobachevsky_patients

UNION ALL

SELECT 
    id as old_id,
    patient_id,
    gender,
    age,
    diagnosis,
    created_at,
    diagnosis_1,
    diagnosis_2,
    diagnosis_3,
    diagnosis_id,
    'arrhythmia' as database_name
FROM public.arrhythmia_patients;

-- Добавляем первичный ключ и индекс для общей таблицы пациентов
ALTER TABLE public.all_patients ADD COLUMN id SERIAL PRIMARY KEY;
CREATE INDEX idx_all_patients_old_id ON public.all_patients (old_id, database_name);
CREATE INDEX idx_all_patients_patient_id ON public.all_patients (patient_id);

-- Создаем общую таблицу записей ЭКГ
CREATE TABLE public.all_ecg_records AS
SELECT 
    r.id as old_record_id,
    p.id as patient_id,  -- Ссылка на общую таблицу пациентов
    r.record_name,
    r.num_signals,
    r.sampling_rate,
    r.num_samples,
    r.lead_name,
    r.filename,
    r.format_type,
    r.adc_gain,
    r.adc_resolution,
    r.adc_zero,
    r.baseline_value,
    r.checksum_value,
    r.signal_index,
    r.signal_data,
    r.created_at,
    'arrhythmia' as database_name
FROM public.arrhythmia_ecg_records r
JOIN public.all_patients p ON r.patient_id = p.old_id AND p.database_name = 'arrhythmia'

UNION ALL

SELECT 
    r.id as old_record_id,
    p.id as patient_id,
    r.record_name,
    r.num_signals,
    r.sampling_rate,
    r.num_samples,
    r.lead_name,
    r.filename,
    r.format_type,
    r.adc_gain,
    r.adc_resolution,
    r.adc_zero,
    r.baseline_value,
    r.checksum_value,
    r.signal_index,
    r.signal_data,
    r.created_at,
    'lobachevsky' as database_name
FROM public.lobachevsky_ecg_records r
JOIN public.all_patients p ON r.patient_id = p.old_id AND p.database_name = 'lobachevsky'

UNION ALL

SELECT 
    r.id as old_record_id,
    p.id as patient_id,
    r.record_name,
    r.num_signals,
    r.sampling_rate,
    r.num_samples,
    r.lead_name,
    r.filename,
    r.format_type,
    r.adc_gain,
    r.adc_resolution,
    r.adc_zero,
    r.baseline_value,
    r.checksum_value,
    r.signal_index,
    r.signal_data,
    r.created_at,
    'ptb_diagnostic' as database_name
FROM public.ptb_diagnostic_ecg_records r
JOIN public.all_patients p ON r.patient_id = p.old_id AND p.database_name = 'ptb_diagnostic'

UNION ALL

SELECT 
    r.id as old_record_id,
    p.id as patient_id,
    r.record_name,
    r.num_signals,
    r.sampling_rate,
    r.num_samples,
    r.lead_name,
    r.filename,
    r.format_type,
    r.adc_gain,
    r.adc_resolution,
    r.adc_zero,
    r.baseline_value,
    r.checksum_value,
    r.signal_index,
    r.signal_data,
    r.created_at,
    'ptb_xl' as database_name
FROM public.ptb_xl_ecg_records r
JOIN public.all_patients p ON r.patient_id = p.old_id AND p.database_name = 'ptb_xl'

UNION ALL

SELECT 
    r.id as old_record_id,
    p.id as patient_id,
    r.record_name,
    r.num_signals,
    r.sampling_rate,
    r.num_samples,
    r.lead_name,
    r.filename,
    r.format_type,
    r.adc_gain,
    r.adc_resolution,
    r.adc_zero,
    r.baseline_value,
    r.checksum_value,
    r.signal_index,
    r.signal_data,
    r.created_at,
    'st_petersburg' as database_name
FROM public.st_petersburg_ecg_records r
JOIN public.all_patients p ON r.patient_id = p.old_id AND p.database_name = 'st_petersburg';

-- Добавляем первичный ключ и индексы для общей таблицы записей ЭКГ
ALTER TABLE public.all_ecg_records ADD COLUMN id SERIAL PRIMARY KEY;
ALTER TABLE public.all_ecg_records ADD CONSTRAINT fk_all_ecg_records_patient 
    FOREIGN KEY (patient_id) REFERENCES public.all_patients(id);

CREATE INDEX idx_all_ecg_records_patient ON public.all_ecg_records (patient_id);
CREATE INDEX idx_all_ecg_records_record_name ON public.all_ecg_records (record_name);
CREATE INDEX idx_all_ecg_records_lead ON public.all_ecg_records (lead_name);
CREATE INDEX idx_all_ecg_records_database ON public.all_ecg_records (database_name);
CREATE UNIQUE INDEX idx_all_ecg_records_unique ON public.all_ecg_records (record_name, lead_name, database_name);
CREATE INDEX idx_all_ecg_records_signal_data ON public.all_ecg_records USING gin (signal_data);