# مكتبة dagster_ssh للغة APL

مكتبة dagster_ssh للغة APL. كلمات عربية للغة APL تلف حزمة Python الحقيقية `dagster_ssh`.

## التثبيت

```
عمار مكتبة تحميل dagster_ssh
```

أو من داخل مشروعك:

```apl
استورد dagster_ssh
```

## الاستخدام

المكتبة بتلف حزمة Python اسمها `dagster_ssh`، فلازم تكون متسطبة:

```
pip install dagster-ssh
```

## الكلمات اللي بتضيفها

**41 عنصراً عربياً** (الدوال: 34، الثوابت: 7).

| الكلمة | تقابل في Python | النوع |
|---|---|---|
| `داجستير_سش_ريساورسيس_SSH_ريساورك` | `dagster_ssh.resources.SSHResource` | دالة |
| `داجستير_سش_ريساورسيس_SSH_ريساورك_جلب_تونيل` | `dagster_ssh.resources.SSHResource.get_tunnel` | دالة |
| `داجستير_سش_ريساورسيس_SSH_ريساورك_جلب_كونيكتيون` | `dagster_ssh.resources.SSHResource.get_connection` | دالة |
| `داجستير_سش_ريساورسيس_SSH_ريساورك_سفتب_بوت` | `dagster_ssh.resources.SSHResource.sftp_put` | دالة |
| `داجستير_سش_ريساورسيس_SSH_ريساورك_سفتب_جلب` | `dagster_ssh.resources.SSHResource.sftp_get` | دالة |
| `داجستير_سش_ريساورسيس_SSH_ريساورك_سيتوب_فور_يكسيكوتيون` | `dagster_ssh.resources.SSHResource.setup_for_execution` | دالة |
| `داجستير_سش_ريساورسيس_SSH_ريساورك_ضبط_لوجير` | `dagster_ssh.resources.SSHResource.set_logger` | دالة |
| `داجستير_سش_ريساورسيس_SSH_ريساورك_موديل_بوست_ينيت` | `dagster_ssh.resources.SSHResource.model_post_init` | دالة |
| `داجستير_سش_ريساورسيس_مفتاح_فروم_نص` | `dagster_ssh.resources.key_from_str` | دالة |
| `داجستير_سش_سش_إعداد_ريسولف_سش_إعداد` | `dagster_ssh.ssh_config.resolve_ssh_config` | دالة |
| `داجستير_سش_سش_إعداد_لوكوب_سش_إعداد` | `dagster_ssh.ssh_config.lookup_ssh_config` | دالة |
| `داجستير_سش_كنون_هوستس_بارس_كنون_هوستس_سطر` | `dagster_ssh.known_hosts.parse_known_hosts_line` | دالة |
| `داجستير_سش_كنون_هوستس_كنون_مفاتيح` | `dagster_ssh.known_hosts.known_keys` | دالة |
| `داجستير_سش_كنون_هوستس_كنون_هوست_مفاتيح` | `dagster_ssh.known_hosts.KnownHostKeys` | دالة |
| `داجستير_سش_كنون_هوستس_مطابقات_باتيرن` | `dagster_ssh.known_hosts.matches_pattern` | دالة |
| `داجستير_سش_كنون_هوستس_مطابقات_هاشيد_اسم` | `dagster_ssh.known_hosts.matches_hashed_name` | دالة |
| `داجستير_سش_كنون_هوستس_مطابقات_هوست` | `dagster_ssh.known_hosts.matches_host` | دالة |
| `داجستير_سش_هوست_مفاتيح_اكسيبت_تشيكيد_هوست_مفتاح_بوليسي` | `dagster_ssh.host_keys.AcceptCheckedHostKeyPolicy` | دالة |
| `داجستير_سش_هوست_مفاتيح_اكسيبت_تشيكيد_هوست_مفتاح_بوليسي_ميسينج_هوست_مفتاح` | `dagster_ssh.host_keys.AcceptCheckedHostKeyPolicy.missing_host_key` | دالة |
| `داجستير_سش_هوست_مفاتيح_بريفيريد_مفتاح_أنواع` | `dagster_ssh.host_keys.preferred_key_types` | دالة |
| `داجستير_سش_هوست_مفاتيح_شا_256_فينجيربرينت` | `dagster_ssh.host_keys.sha256_fingerprint` | دالة |
| `داجستير_سش_هوست_مفاتيح_كلينت_ترانسبورت_فاكتوري` | `dagster_ssh.host_keys.client_transport_factory` | دالة |
| `داجستير_سش_هوست_مفاتيح_كلينت_كنون_هوستس_ترانسبورت` | `dagster_ssh.host_keys.ClientKnownHostsTransport` | دالة |
| `داجستير_سش_هوست_مفاتيح_كلينت_كنون_هوستس_ترانسبورت_ريجيكتيد` | `dagster_ssh.host_keys.ClientKnownHostsTransport.rejected` | دالة |
| `داجستير_سش_هوست_مفاتيح_كلينت_كنون_هوستس_ترانسبورت_ميسماتشيد` | `dagster_ssh.host_keys.ClientKnownHostsTransport.mismatched` | دالة |
| `داجستير_سش_هوست_مفاتيح_كنون_هوست_تونيل_فورواردير` | `dagster_ssh.host_keys.KnownHostTunnelForwarder` | دالة |
| `داجستير_سش_هوست_مفاتيح_كنون_هوستس_اسم` | `dagster_ssh.host_keys.known_hosts_name` | دالة |
| `داجستير_سش_هوست_مفاتيح_كنون_هوستس_ترانسبورت` | `dagster_ssh.host_keys.KnownHostsTransport` | دالة |
| `داجستير_سش_هوست_مفاتيح_كنون_هوستس_ترانسبورت_بدء_كلينت` | `dagster_ssh.host_keys.KnownHostsTransport.start_client` | دالة |
| `داجستير_سش_هوست_مفاتيح_كنون_هوستس_ترانسبورت_تشيك_اجينست` | `dagster_ssh.host_keys.KnownHostsTransport.check_against` | دالة |
| `داجستير_سش_هوست_مفاتيح_كنون_هوستس_ترانسبورت_ريجيكتيد` | `dagster_ssh.host_keys.KnownHostsTransport.rejected` | دالة |
| `داجستير_سش_هوست_مفاتيح_كنون_هوستس_ترانسبورت_ميسماتشيد` | `dagster_ssh.host_keys.KnownHostsTransport.mismatched` | دالة |
| `داجستير_سش_هوست_مفاتيح_هل_ليستيد` | `dagster_ssh.host_keys.is_listed` | دالة |
| `داجستير_سش_هوست_مفاتيح_هوست_مفتاح_ريجيكتيد_خطأ` | `dagster_ssh.host_keys.HostKeyRejectedError` | دالة |
| `داجستير_سش_ريساورسيس_SSH_PORT` | `dagster_ssh.resources.SSH_PORT` | ثابت |
| `داجستير_سش_ريساورسيس_سيستيم_KNOWN_HOSTS_FILE` | `dagster_ssh.resources.SYSTEM_KNOWN_HOSTS_FILE` | ثابت |
| `داجستير_سش_سش_إعداد_SSH_PORT` | `dagster_ssh.ssh_config.SSH_PORT` | ثابت |
| `داجستير_سش_سش_إعداد_SSH_إعداد_FILE` | `dagster_ssh.ssh_config.SSH_CONFIG_FILE` | ثابت |
| `داجستير_سش_هوست_مفاتيح_SSH_PORT` | `dagster_ssh.host_keys.SSH_PORT` | ثابت |
| `داجستير_سش_هوست_مفاتيح_SSH_إعداد_FILE` | `dagster_ssh.host_keys.SSH_CONFIG_FILE` | ثابت |
| `داجستير_سش_هوست_مفاتيح_TRUST_HOST_HINT` | `dagster_ssh.host_keys.TRUST_HOST_HINT` | ثابت |
