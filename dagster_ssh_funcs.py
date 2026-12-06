"""مولّد تلقائياً — مكتبة dagster_ssh لـ APL.

مكتبة dagster_ssh للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية dagster_ssh، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

DAGSTER_SSH_FUNCS = {
    "داجستير_سش_ريساورسيس_SSH_ريساورك": "dagster_ssh.resources.SSHResource",
    "داجستير_سش_ريساورسيس_SSH_ريساورك_جلب_تونيل": "dagster_ssh.resources.SSHResource.get_tunnel",
    "داجستير_سش_ريساورسيس_SSH_ريساورك_جلب_كونيكتيون": "dagster_ssh.resources.SSHResource.get_connection",
    "داجستير_سش_ريساورسيس_SSH_ريساورك_سفتب_بوت": "dagster_ssh.resources.SSHResource.sftp_put",
    "داجستير_سش_ريساورسيس_SSH_ريساورك_سفتب_جلب": "dagster_ssh.resources.SSHResource.sftp_get",
    "داجستير_سش_ريساورسيس_SSH_ريساورك_سيتوب_فور_يكسيكوتيون": "dagster_ssh.resources.SSHResource.setup_for_execution",
    "داجستير_سش_ريساورسيس_SSH_ريساورك_ضبط_لوجير": "dagster_ssh.resources.SSHResource.set_logger",
    "داجستير_سش_ريساورسيس_SSH_ريساورك_موديل_بوست_ينيت": "dagster_ssh.resources.SSHResource.model_post_init",
    "داجستير_سش_ريساورسيس_مفتاح_فروم_نص": "dagster_ssh.resources.key_from_str",
    "داجستير_سش_سش_إعداد_ريسولف_سش_إعداد": "dagster_ssh.ssh_config.resolve_ssh_config",
    "داجستير_سش_سش_إعداد_لوكوب_سش_إعداد": "dagster_ssh.ssh_config.lookup_ssh_config",
    "داجستير_سش_كنون_هوستس_بارس_كنون_هوستس_سطر": "dagster_ssh.known_hosts.parse_known_hosts_line",
    "داجستير_سش_كنون_هوستس_كنون_مفاتيح": "dagster_ssh.known_hosts.known_keys",
    "داجستير_سش_كنون_هوستس_كنون_هوست_مفاتيح": "dagster_ssh.known_hosts.KnownHostKeys",
    "داجستير_سش_كنون_هوستس_مطابقات_باتيرن": "dagster_ssh.known_hosts.matches_pattern",
    "داجستير_سش_كنون_هوستس_مطابقات_هاشيد_اسم": "dagster_ssh.known_hosts.matches_hashed_name",
    "داجستير_سش_كنون_هوستس_مطابقات_هوست": "dagster_ssh.known_hosts.matches_host",
    "داجستير_سش_هوست_مفاتيح_اكسيبت_تشيكيد_هوست_مفتاح_بوليسي": "dagster_ssh.host_keys.AcceptCheckedHostKeyPolicy",
    "داجستير_سش_هوست_مفاتيح_اكسيبت_تشيكيد_هوست_مفتاح_بوليسي_ميسينج_هوست_مفتاح": "dagster_ssh.host_keys.AcceptCheckedHostKeyPolicy.missing_host_key",
    "داجستير_سش_هوست_مفاتيح_بريفيريد_مفتاح_أنواع": "dagster_ssh.host_keys.preferred_key_types",
    "داجستير_سش_هوست_مفاتيح_شا_256_فينجيربرينت": "dagster_ssh.host_keys.sha256_fingerprint",
    "داجستير_سش_هوست_مفاتيح_كلينت_ترانسبورت_فاكتوري": "dagster_ssh.host_keys.client_transport_factory",
    "داجستير_سش_هوست_مفاتيح_كلينت_كنون_هوستس_ترانسبورت": "dagster_ssh.host_keys.ClientKnownHostsTransport",
    "داجستير_سش_هوست_مفاتيح_كلينت_كنون_هوستس_ترانسبورت_ريجيكتيد": "dagster_ssh.host_keys.ClientKnownHostsTransport.rejected",
    "داجستير_سش_هوست_مفاتيح_كلينت_كنون_هوستس_ترانسبورت_ميسماتشيد": "dagster_ssh.host_keys.ClientKnownHostsTransport.mismatched",
    "داجستير_سش_هوست_مفاتيح_كنون_هوست_تونيل_فورواردير": "dagster_ssh.host_keys.KnownHostTunnelForwarder",
    "داجستير_سش_هوست_مفاتيح_كنون_هوستس_اسم": "dagster_ssh.host_keys.known_hosts_name",
    "داجستير_سش_هوست_مفاتيح_كنون_هوستس_ترانسبورت": "dagster_ssh.host_keys.KnownHostsTransport",
    "داجستير_سش_هوست_مفاتيح_كنون_هوستس_ترانسبورت_بدء_كلينت": "dagster_ssh.host_keys.KnownHostsTransport.start_client",
    "داجستير_سش_هوست_مفاتيح_كنون_هوستس_ترانسبورت_تشيك_اجينست": "dagster_ssh.host_keys.KnownHostsTransport.check_against",
    "داجستير_سش_هوست_مفاتيح_كنون_هوستس_ترانسبورت_ريجيكتيد": "dagster_ssh.host_keys.KnownHostsTransport.rejected",
    "داجستير_سش_هوست_مفاتيح_كنون_هوستس_ترانسبورت_ميسماتشيد": "dagster_ssh.host_keys.KnownHostsTransport.mismatched",
    "داجستير_سش_هوست_مفاتيح_هل_ليستيد": "dagster_ssh.host_keys.is_listed",
    "داجستير_سش_هوست_مفاتيح_هوست_مفتاح_ريجيكتيد_خطأ": "dagster_ssh.host_keys.HostKeyRejectedError",
}

DAGSTER_SSH_CONSTS = {
    "داجستير_سش_ريساورسيس_SSH_PORT": "dagster_ssh.resources.SSH_PORT",
    "داجستير_سش_ريساورسيس_سيستيم_KNOWN_HOSTS_FILE": "dagster_ssh.resources.SYSTEM_KNOWN_HOSTS_FILE",
    "داجستير_سش_سش_إعداد_SSH_PORT": "dagster_ssh.ssh_config.SSH_PORT",
    "داجستير_سش_سش_إعداد_SSH_إعداد_FILE": "dagster_ssh.ssh_config.SSH_CONFIG_FILE",
    "داجستير_سش_هوست_مفاتيح_SSH_PORT": "dagster_ssh.host_keys.SSH_PORT",
    "داجستير_سش_هوست_مفاتيح_SSH_إعداد_FILE": "dagster_ssh.host_keys.SSH_CONFIG_FILE",
    "داجستير_سش_هوست_مفاتيح_TRUST_HOST_HINT": "dagster_ssh.host_keys.TRUST_HOST_HINT",
}

IMPORT_MODULES = ['dagster_ssh', 'dagster_ssh.host_keys', 'dagster_ssh.known_hosts', 'dagster_ssh.resources', 'dagster_ssh.ssh_config']
IMPORT_CHECK = r"(?<![\w.])(?:dagster_ssh)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

DAGSTER_SSH_HELP = [
    "# dagster_ssh - مكتبة dagster_ssh للغة APL",
]

_DAGSTER_SSH_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _dagster_ssh_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in DAGSTER_SSH_CONSTS:
        return DAGSTER_SSH_CONSTS[word]
    if word in DAGSTER_SSH_FUNCS:
        return DAGSTER_SSH_FUNCS[word] + (open_paren or "")
    return match.group(0)


def DAGSTER_SSH_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _DAGSTER_SSH_TOKEN.sub(_dagster_ssh_replace, text)
