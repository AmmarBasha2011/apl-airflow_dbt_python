"""مولّد تلقائياً — مكتبة airflow_dbt_python لـ APL.

مكتبة airflow_dbt_python للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية airflow_dbt_python، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

AIRFLOW_DBT_PYTHON_FUNCS = {
    "يرفلو_دبت_بيثون_هوكس_تارجيت_تري_ديكود_أساس_64": "airflow_dbt_python.hooks.target.try_decode_base64",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_بوستجريس_هوك": "airflow_dbt_python.hooks.target.DbtPostgresHook",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_بوستجريس_هوك_جلب_دبت_ديتيلس_فروم_كونيكتيون": "airflow_dbt_python.hooks.target.DbtPostgresHook.get_dbt_details_from_connection",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_بيج_كويري_هوك": "airflow_dbt_python.hooks.target.DbtBigQueryHook",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_ترينو_هوك": "airflow_dbt_python.hooks.target.DbtTrinoHook",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_ريدشيفت_هوك": "airflow_dbt_python.hooks.target.DbtRedshiftHook",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_سبارك_هوك": "airflow_dbt_python.hooks.target.DbtSparkHook",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_سنوفلاك_هوك": "airflow_dbt_python.hooks.target.DbtSnowflakeHook",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_كونيكتيون_بارام": "airflow_dbt_python.hooks.target.DbtConnectionParam",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_كونيكتيون_شرط_بارام": "airflow_dbt_python.hooks.target.DbtConnectionConditionParam",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_كونيكتيون_شرط_بارام_ريسولف": "airflow_dbt_python.hooks.target.DbtConnectionConditionParam.resolve",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_كونيكتيون_هوك": "airflow_dbt_python.hooks.target.DbtConnectionHook",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_كونيكتيون_هوك_جلب_دب_كون_هوك": "airflow_dbt_python.hooks.target.DbtConnectionHook.get_db_conn_hook",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_كونيكتيون_هوك_جلب_دبت_تارجيت_فروم_كونيكتيون": "airflow_dbt_python.hooks.target.DbtConnectionHook.get_dbt_target_from_connection",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_كونيكتيون_هوك_جلب_دبت_ديتيلس_فروم_كونيكتيون": "airflow_dbt_python.hooks.target.DbtConnectionHook.get_dbt_details_from_connection",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_دبت_كونيكتيون_هوك_ميتا": "airflow_dbt_python.hooks.target.DbtConnectionHookMeta",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_ريسولفير_شرط": "airflow_dbt_python.hooks.target.ResolverCondition",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_ريسولفير_نتيجة": "airflow_dbt_python.hooks.target.ResolverResult",
    "يرفلو_دبت_بيثون_هوكس_تارجيت_ماك_يكسترا_ديجسون_ريسولفير": "airflow_dbt_python.hooks.target.make_extra_dejson_resolver",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_تاسك_نتيجة": "airflow_dbt_python.hooks.dbt.DbtTaskResult",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_تيمبوراري_ديريكتوري": "airflow_dbt_python.hooks.dbt.DbtTemporaryDirectory",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_هوك": "airflow_dbt_python.hooks.dbt.DbtHook",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_هوك_بريبار_ديريكتوري": "airflow_dbt_python.hooks.dbt.DbtHook.prepare_directory",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_هوك_جلب_دبت_تارجيت_هوك": "airflow_dbt_python.hooks.dbt.DbtHook.get_dbt_target_hook",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_هوك_جلب_دبت_تاسك_إعداد": "airflow_dbt_python.hooks.dbt.DbtHook.get_dbt_task_config",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_هوك_جلب_فس_هوك": "airflow_dbt_python.hooks.dbt.DbtHook.get_fs_hook",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_هوك_دبت_ديريكتوري": "airflow_dbt_python.hooks.dbt.DbtHook.dbt_directory",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_هوك_دونلود_دبت_بروجيكت": "airflow_dbt_python.hooks.dbt.DbtHook.download_dbt_project",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_هوك_دونلود_دبت_بروفيليس": "airflow_dbt_python.hooks.dbt.DbtHook.download_dbt_profiles",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_هوك_سيتوب_دبت_تسجيل": "airflow_dbt_python.hooks.dbt.DbtHook.setup_dbt_logging",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_هوك_شغّل_دبت_تاسك": "airflow_dbt_python.hooks.dbt.DbtHook.run_dbt_task",
    "يرفلو_دبت_بيثون_هوكس_دبت_دبت_هوك_وبلود_دبت_بروجيكت": "airflow_dbt_python.hooks.dbt.DbtHook.upload_dbt_project",
    "يرفلو_دبت_بيثون_هوكس_فس_دبت_FS_هوك": "airflow_dbt_python.hooks.fs.DbtFSHook",
    "يرفلو_دبت_بيثون_هوكس_فس_دبت_FS_هوك_دونلود_دبت_بروجيكت": "airflow_dbt_python.hooks.fs.DbtFSHook.download_dbt_project",
    "يرفلو_دبت_بيثون_هوكس_فس_دبت_FS_هوك_دونلود_دبت_بروفيليس": "airflow_dbt_python.hooks.fs.DbtFSHook.download_dbt_profiles",
    "يرفلو_دبت_بيثون_هوكس_فس_دبت_FS_هوك_وبلود_دبت_بروجيكت": "airflow_dbt_python.hooks.fs.DbtFSHook.upload_dbt_project",
    "يرفلو_دبت_بيثون_هوكس_فس_لوكال_دبت_لوكال_فس_هوك": "airflow_dbt_python.hooks.fs.local.DbtLocalFsHook",
    "يرفلو_دبت_بيثون_هوكس_فس_لوكال_دبت_لوكال_فس_هوك_انسخ": "airflow_dbt_python.hooks.fs.local.DbtLocalFsHook.copy",
    "يرفلو_دبت_بيثون_هوكس_فس_لوكال_دبت_لوكال_فس_هوك_انسخ_واحد": "airflow_dbt_python.hooks.fs.local.DbtLocalFsHook.copy_one",
    "يرفلو_دبت_بيثون_هوكس_فس_لوكال_دبت_لوكال_فس_هوك_جلب_ورل": "airflow_dbt_python.hooks.fs.local.DbtLocalFsHook.get_url",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_أساس_وبيراتور": "airflow_dbt_python.operators.dbt.DbtBaseOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_أساس_وبيراتور_كسكوم_بوش_دبت_ريسولتس": "airflow_dbt_python.operators.dbt.DbtBaseOperator.xcom_push_dbt_results",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_أساس_وبيراتور_ماك_شغّل_ريسولتس_سيرياليزابل": "airflow_dbt_python.operators.dbt.DbtBaseOperator.make_run_results_serializable",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_أساس_وبيراتور_يكسيكوت": "airflow_dbt_python.operators.dbt.DbtBaseOperator.execute",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_بارس_وبيراتور": "airflow_dbt_python.operators.dbt.DbtParseOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_بويلد_وبيراتور": "airflow_dbt_python.operators.dbt.DbtBuildOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_تيست_وبيراتور": "airflow_dbt_python.operators.dbt.DbtTestOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_دوكس_جينيرات_وبيراتور": "airflow_dbt_python.operators.dbt.DbtDocsGenerateOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_ديبس_وبيراتور": "airflow_dbt_python.operators.dbt.DbtDepsOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_ديبوج_وبيراتور": "airflow_dbt_python.operators.dbt.DbtDebugOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_ساورك_فريشنيس_وبيراتور": "airflow_dbt_python.operators.dbt.DbtSourceFreshnessOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_سنابشوت_وبيراتور": "airflow_dbt_python.operators.dbt.DbtSnapshotOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_سيد_وبيراتور": "airflow_dbt_python.operators.dbt.DbtSeedOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_شغّل_وبيراتور": "airflow_dbt_python.operators.dbt.DbtRunOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_شغّل_وبيراتيون_وبيراتور": "airflow_dbt_python.operators.dbt.DbtRunOperationOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_كلين_وبيراتور": "airflow_dbt_python.operators.dbt.DbtCleanOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_كومبيل_وبيراتور": "airflow_dbt_python.operators.dbt.DbtCompileOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_دبت_لس_وبيراتور": "airflow_dbt_python.operators.dbt.DbtLsOperator",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_شغّل_نتيجة_فاكتوري": "airflow_dbt_python.operators.dbt.run_result_factory",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_أساس_إعداد": "airflow_dbt_python.utils.configs.BaseConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_أساس_إعداد_إنشاء_دبت_بروجيكت_اند_بروفيل": "airflow_dbt_python.utils.configs.BaseConfig.create_dbt_project_and_profile",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_أساس_إعداد_إنشاء_دبت_بروفيل": "airflow_dbt_python.utils.configs.BaseConfig.create_dbt_profile",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_أساس_إعداد_إنشاء_دبت_تاسك": "airflow_dbt_python.utils.configs.BaseConfig.create_dbt_task",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_أساس_إعداد_إنشاء_رونتيم_إعداد": "airflow_dbt_python.utils.configs.BaseConfig.create_runtime_config",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_أساس_إعداد_باتش_مانيفيست_تاسك": "airflow_dbt_python.utils.configs.BaseConfig.patch_manifest_task",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_أساس_إعداد_ضبط_أعلام_فروم_دبت_بروجيكت_ملف": "airflow_dbt_python.utils.configs.BaseConfig.set_flags_from_dbt_project_file",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_أساس_إعداد_ضبط_موتوالي_يكسكلوسيف_اتريبوتيس": "airflow_dbt_python.utils.configs.BaseConfig.set_mutually_exclusive_attributes",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_إعداد_فاكتوري": "airflow_dbt_python.utils.configs.ConfigFactory",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_إعداد_فاكتوري_إنشاء_إعداد": "airflow_dbt_python.utils.configs.ConfigFactory.create_config",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_بارس_تاسك_إعداد": "airflow_dbt_python.utils.configs.ParseTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_بارس_يامل_ارجس": "airflow_dbt_python.utils.configs.parse_yaml_args",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_بويلد_تاسك_إعداد": "airflow_dbt_python.utils.configs.BuildTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_تابل_موتابيليتي_إعداد": "airflow_dbt_python.utils.configs.TableMutabilityConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_تيست_تاسك_إعداد": "airflow_dbt_python.utils.configs.TestTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_جينيرات_تاسك_إعداد": "airflow_dbt_python.utils.configs.GenerateTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_ديبس_تاسك_إعداد": "airflow_dbt_python.utils.configs.DepsTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_ديبوج_تاسك_إعداد": "airflow_dbt_python.utils.configs.DebugTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_ساورك_فريشنيس_تاسك_إعداد": "airflow_dbt_python.utils.configs.SourceFreshnessTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_سنابشوت_تاسك_إعداد": "airflow_dbt_python.utils.configs.SnapshotTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_سيد_تاسك_إعداد": "airflow_dbt_python.utils.configs.SeedTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_سيليكتيون_إعداد": "airflow_dbt_python.utils.configs.SelectionConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_شغّل_تاسك_إعداد": "airflow_dbt_python.utils.configs.RunTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_شغّل_وبيراتيون_تاسك_إعداد": "airflow_dbt_python.utils.configs.RunOperationTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_قائمة_تاسك_إعداد": "airflow_dbt_python.utils.configs.ListTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_كلين_تاسك_إعداد": "airflow_dbt_python.utils.configs.CleanTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_كومبيل_تاسك_إعداد": "airflow_dbt_python.utils.configs.CompileTaskConfig",
    "يرفلو_دبت_بيثون_وتيلس_ورل_HTTP_اوثينتيكاتيون": "airflow_dbt_python.utils.url.HTTPAuthentication",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL": "airflow_dbt_python.utils.url.URL",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_اربط": "airflow_dbt_python.utils.url.URL.join",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_ارتشيف": "airflow_dbt_python.utils.url.URL.archive",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_ريلاتيف_إلى": "airflow_dbt_python.utils.url.URL.relative_to",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_فروم_أجزاء": "airflow_dbt_python.utils.url.URL.from_parts",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_مكدير": "airflow_dbt_python.utils.url.URL.mkdir",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_هل_ابسولوت": "airflow_dbt_python.utils.url.URL.is_absolute",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_هل_ارتشيف": "airflow_dbt_python.utils.url.URL.is_archive",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_هل_تارفيل": "airflow_dbt_python.utils.url.URL.is_tarfile",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_هل_دير": "airflow_dbt_python.utils.url.URL.is_dir",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_هل_ريلاتيف_إلى": "airflow_dbt_python.utils.url.URL.is_relative_to",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_هل_زيبفيل": "airflow_dbt_python.utils.url.URL.is_zipfile",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_هل_لوكال": "airflow_dbt_python.utils.url.URL.is_local",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_ونلينك": "airflow_dbt_python.utils.url.URL.unlink",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_يكستراكت": "airflow_dbt_python.utils.url.URL.extract",
    "يرفلو_دبت_بيثون_وتيلس_ورل_URL_يكسيستس": "airflow_dbt_python.utils.url.URL.exists",
    "يرفلو_دبت_بيثون_وتيلس_ورل_اضمم_دير_فروم_ورل": "airflow_dbt_python.utils.url.zip_dir_from_url",
    "يرفلو_دبت_بيثون_وتيلس_ورل_تار_دير_فروم_ورل": "airflow_dbt_python.utils.url.tar_dir_from_url",
    "يرفلو_دبت_بيثون_وتيلس_ورل_سوبورتيد_ارتشيفيس": "airflow_dbt_python.utils.url.SupportedArchives",
    "يرفلو_دبت_بيثون_وتيلس_ورل_يكستراكت_اضمم_ورل": "airflow_dbt_python.utils.url.extract_zip_url",
    "يرفلو_دبت_بيثون_وتيلس_ورل_يكستراكت_تار_ورل": "airflow_dbt_python.utils.url.extract_tar_url",
    "يرفلو_دبت_بيثون_وتيلس_ينف_حدّث_ينفيرونمينت": "airflow_dbt_python.utils.env.update_environment",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_اوتبوت": "airflow_dbt_python.utils.enums.Output",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_سجل_فورمات": "airflow_dbt_python.utils.enums.LogFormat",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_فروم_نص_ينوم": "airflow_dbt_python.utils.enums.FromStrEnum",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_فروم_نص_ينوم_فروم_نص": "airflow_dbt_python.utils.enums.FromStrEnum.from_str",
}

AIRFLOW_DBT_PYTHON_CONSTS = {
    "يرفلو_دبت_بيثون_هوكس_دبت_TYPE_تشيكينج": "airflow_dbt_python.hooks.dbt.TYPE_CHECKING",
    "يرفلو_دبت_بيثون_هوكس_فس_لوكال_يرفلو_V_3_0_PLUS": "airflow_dbt_python.hooks.fs.local.AIRFLOW_V_3_0_PLUS",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_TYPE_تشيكينج": "airflow_dbt_python.operators.dbt.TYPE_CHECKING",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_XCOM_ريتورن_KEY": "airflow_dbt_python.operators.dbt.XCOM_RETURN_KEY",
    "يرفلو_دبت_بيثون_وبيراتورس_دبت_يرفلو_V_3_0_PLUS": "airflow_dbt_python.operators.dbt.AIRFLOW_V_3_0_PLUS",
    "يرفلو_دبت_بيثون_وتيلس_فيرسيون_DBT_ينستاليد_1_8": "airflow_dbt_python.utils.version.DBT_INSTALLED_1_8",
    "يرفلو_دبت_بيثون_وتيلس_فيرسيون_DBT_ينستاليد_1_9": "airflow_dbt_python.utils.version.DBT_INSTALLED_1_9",
    "يرفلو_دبت_بيثون_وتيلس_فيرسيون_DBT_ينستاليد_GTE_1_10_7": "airflow_dbt_python.utils.version.DBT_INSTALLED_GTE_1_10_7",
    "يرفلو_دبت_بيثون_وتيلس_فيرسيون_DBT_ينستاليد_GTE_1_12": "airflow_dbt_python.utils.version.DBT_INSTALLED_GTE_1_12",
    "يرفلو_دبت_بيثون_وتيلس_فيرسيون_DBT_ينستاليد_GTE_1_9": "airflow_dbt_python.utils.version.DBT_INSTALLED_GTE_1_9",
    "يرفلو_دبت_بيثون_وتيلس_فيرسيون_يرفلو_V_3_0": "airflow_dbt_python.utils.version.AIRFLOW_V_3_0",
    "يرفلو_دبت_بيثون_وتيلس_فيرسيون_يرفلو_V_3_0_PLUS": "airflow_dbt_python.utils.version.AIRFLOW_V_3_0_PLUS",
    "يرفلو_دبت_بيثون_وتيلس_فيرسيون_يرفلو_V_3_1_PLUS": "airflow_dbt_python.utils.version.AIRFLOW_V_3_1_PLUS",
    "يرفلو_دبت_بيثون_وتيلس_فيرسيون_يرفلو_V_3_3_PLUS": "airflow_dbt_python.utils.version.AIRFLOW_V_3_3_PLUS",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_DBT_ينستاليد_GTE_1_10_7": "airflow_dbt_python.utils.configs.DBT_INSTALLED_GTE_1_10_7",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_DBT_ينستاليد_GTE_1_12": "airflow_dbt_python.utils.configs.DBT_INSTALLED_GTE_1_12",
    "يرفلو_دبت_بيثون_وتيلس_كونفيجس_DBT_ينستاليد_GTE_1_9": "airflow_dbt_python.utils.configs.DBT_INSTALLED_GTE_1_9",
    "يرفلو_دبت_بيثون_وتيلس_ورل_سوبورتيد_ارتشيفيس_TAR": "airflow_dbt_python.utils.url.SupportedArchives.TAR",
    "يرفلو_دبت_بيثون_وتيلس_ورل_سوبورتيد_ارتشيفيس_ZIP": "airflow_dbt_python.utils.url.SupportedArchives.ZIP",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_اوتبوت_JSON": "airflow_dbt_python.utils.enums.Output.JSON",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_اوتبوت_NAME": "airflow_dbt_python.utils.enums.Output.NAME",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_اوتبوت_PATH": "airflow_dbt_python.utils.enums.Output.PATH",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_اوتبوت_سيليكتور": "airflow_dbt_python.utils.enums.Output.SELECTOR",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_سجل_فورمات_DEBUG": "airflow_dbt_python.utils.enums.LogFormat.DEBUG",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_سجل_فورمات_JSON": "airflow_dbt_python.utils.enums.LogFormat.JSON",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_سجل_فورمات_TEXT": "airflow_dbt_python.utils.enums.LogFormat.TEXT",
    "يرفلو_دبت_بيثون_وتيلس_ينومس_سجل_فورمات_افتراضي": "airflow_dbt_python.utils.enums.LogFormat.DEFAULT",
}

IMPORT_MODULES = ['airflow_dbt_python', 'airflow_dbt_python.hooks.dbt', 'airflow_dbt_python.hooks.fs', 'airflow_dbt_python.hooks.fs.local', 'airflow_dbt_python.hooks.target', 'airflow_dbt_python.operators.dbt', 'airflow_dbt_python.utils.configs', 'airflow_dbt_python.utils.enums', 'airflow_dbt_python.utils.env', 'airflow_dbt_python.utils.url', 'airflow_dbt_python.utils.version']
IMPORT_CHECK = r"(?<![\w.])(?:airflow_dbt_python)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

AIRFLOW_DBT_PYTHON_HELP = [
    "# airflow_dbt_python - مكتبة airflow_dbt_python للغة APL",
]

_AIRFLOW_DBT_PYTHON_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _airflow_dbt_python_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in AIRFLOW_DBT_PYTHON_CONSTS:
        return AIRFLOW_DBT_PYTHON_CONSTS[word]
    if word in AIRFLOW_DBT_PYTHON_FUNCS:
        return AIRFLOW_DBT_PYTHON_FUNCS[word] + (open_paren or "")
    return match.group(0)


def AIRFLOW_DBT_PYTHON_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _AIRFLOW_DBT_PYTHON_TOKEN.sub(_airflow_dbt_python_replace, text)
