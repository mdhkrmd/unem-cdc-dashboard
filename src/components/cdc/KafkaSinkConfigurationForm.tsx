import { useMemo, useState } from "react";
import { ChevronDown, Lock, Settings, Send, Unlock, Upload } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@/components/ui/collapsible";
import { ScrollArea } from "@/components/ui/scroll-area";
import { apiUrl } from "@/lib/api";
import { toast } from "sonner";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";

interface KafkaSinkConfigurationFormProps {
  connectHostPort: string;
  onSuccess?: (hostPort?: string) => void;
  onConnectHostPortChange?: (hostPort: string) => void;
  mode?: "add" | "edit";
  connectorName?: string;
  initialValues?: Record<string, string>;
}

type DeploymentMode = "managed_connect" | "broker_only";
type OutputFormat = "normal" | "flat";
type FlatPluginStatus = "idle" | "checking" | "available" | "missing" | "error";
type SecurityProtocol = "PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL";
type SaslMechanism = "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512";
type CredentialInputMode = "raw" | "config_provider";
type StoreKind = "truststore" | "keystore";
type StoreLocationKey = "sslTruststoreLocation" | "sslKeystoreLocation";
type StoreUploadKey = "source-truststore" | "source-keystore" | "target-truststore" | "target-keystore";

interface ClusterSecurityConfig {
  securityProtocol: SecurityProtocol;
  credentialInputMode: CredentialInputMode;
  saslMechanism: SaslMechanism;
  saslUsername: string;
  saslPassword: string;
  saslJaasConfig: string;
  saslJaasConfigReference: string;
  sslTruststoreLocation: string;
  sslTruststorePassword: string;
  sslTruststorePasswordReference: string;
  sslTruststoreType: string;
  sslKeystoreLocation: string;
  sslKeystorePassword: string;
  sslKeystorePasswordReference: string;
  sslKeyPassword: string;
  sslKeyPasswordReference: string;
  sslKeystoreType: string;
  sslEndpointIdentificationAlgorithm: string;
}

interface FieldDefinition {
  key: string;
  label: string;
  required: boolean;
  type?: "text" | "password";
}

interface StoreUploadState {
  file?: File;
  uploading: boolean;
}

interface SecretUploadResponse {
  connectPath?: string;
  filename?: string;
  detail?: unknown;
}

const kafkaSinkFieldHoverDocs: Record<string, string> = {
  name: "Nama unik connector mirror agar mudah dibedakan antar environment.",
  "connector.class": "Gunakan MirrorSourceConnector untuk mereplikasi topic dari source Kafka ke another Kafka.",
  "tasks.max": "Jumlah task paralel connector mirror. Umumnya dimulai dari 1.",
  "source.cluster.alias": "Alias logical untuk cluster source (dipakai di konfigurasi internal mirror).",
  "target.cluster.alias": "Alias logical untuk cluster target (dipakai di konfigurasi internal mirror).",
  "source.cluster.bootstrap.servers": "Alamat broker Kafka sumber yang akan dibaca connector.",
  "target.cluster.bootstrap.servers": "Alamat broker Kafka target tempat topic hasil replikasi dikirim.",
  topics: "Daftar topic yang akan direplikasi, dipisahkan koma jika lebih dari satu topic.",
  "key.converter": "Converter untuk key message Kafka pada connector mirror.",
  "value.converter": "Converter untuk value message Kafka pada connector mirror.",
  "emit.heartbeats.enabled": "Jika true, connector mengirim heartbeat untuk menjaga metadata sinkron.",
  "refresh.topics.enabled": "Jika true, connector akan refresh daftar topic secara berkala.",
  "refresh.topics.interval.seconds": "Interval detik untuk refresh daftar topic mirror.",
  "sync.topic.configs.enabled": "Jika true, konfigurasi topic source akan disinkronkan ke target.",
  "sync.topic.acls.enabled": "Jika true, ACL topic ikut disinkronkan (jika didukung environment).",
  "replication.policy.class": "IdentityReplicationPolicy menjaga nama topic tetap sama di cluster target.",
  sinkTargetName: "Nama sink target yang disimpan di registry backend agar tujuan sink Kafka mudah dikenali saat membuat sinkronisasi.",
  outputFormat: "Normal JSON akan mirror pesan apa adanya. Flat JSON akan unwrap envelope Debezium dan flatten value sebelum dikirim ke Kafka target.",
  "transforms.jsonFlatten.delimiter": "Pemisah field nested hasil flatten, misalnya customer.name menjadi customer_name saat delimiter memakai underscore.",
  "transforms.jsonFlatten.type": "Custom SMT dari engine CDC untuk parse JSON Debezium dari MirrorSourceConnector lalu menghasilkan JSON flat.",
  "transforms.jsonFlatten.unwrap.debezium": "Jika true, payload.after atau after dipakai sebagai row utama sebelum flatten.",
  "transforms.jsonFlatten.add.fields": "Metadata Debezium yang ikut dibawa ke output flat, misalnya op.",
  "transforms.jsonFlatten.drop.tombstones": "Jika true, tombstone null dari Kafka akan dibuang.",
  "transforms.jsonFlatten.delete.handling.mode": "rewrite memakai before dan menambah __deleted=true untuk event delete; drop membuang delete; none tidak menandai delete.",
  securityProtocol: "Protocol keamanan Kafka. PLAINTEXT tidak memakai SSL/SASL; SASL_PLAINTEXT memakai login tanpa TLS; SSL memakai TLS; SASL_SSL memakai login + TLS.",
  saslMechanism: "Mekanisme login SASL. PLAIN paling sederhana untuk simulasi; SCRAM lebih umum untuk production.",
  credentialInputMode: "Raw Value mengirim secret literal ke Kafka Connect. ConfigProvider Reference mengirim placeholder seperti ${file:/kafka/secrets/source.properties:sasl.jaas.config}.",
  saslJaasConfig: "JAAS config manual. Jika kosong, form membuat otomatis dari username/password.",
  sslTruststoreLocation: "Path truststore di Kafka Connect target/container, bukan path laptop browser. Mount file JKS dulu ke container Connect.",
  sslKeystoreLocation: "Path keystore di Kafka Connect target/container jika broker meminta client certificate.",
};

const essentialFields: FieldDefinition[] = [
  { key: "name", label: "Nama Connector", required: true },
  { key: "connector.class", label: "Jenis Connector", required: true },
  { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: true },
  { key: "source.cluster.alias", label: "Source Cluster Alias", required: true },
  { key: "target.cluster.alias", label: "Target Cluster Alias", required: true },
  {
    key: "source.cluster.bootstrap.servers",
    label: "Source Cluster Bootstrap Servers",
    required: true,
  },
  {
    key: "target.cluster.bootstrap.servers",
    label: "Target Cluster Bootstrap Servers",
    required: true,
  },
  { key: "topics", label: "Topik Kafka", required: true },
  { key: "key.converter", label: "Key Converter", required: true },
  { key: "value.converter", label: "Value Converter", required: true },
];

const optionalFields: FieldDefinition[] = [
  { key: "emit.heartbeats.enabled", label: "Emit Heartbeats Enabled", required: false },
  { key: "refresh.topics.enabled", label: "Refresh Topics Enabled", required: false },
  {
    key: "refresh.topics.interval.seconds",
    label: "Refresh Topics Interval Seconds",
    required: false,
  },
  { key: "sync.topic.configs.enabled", label: "Sync Topic Configs Enabled", required: false },
  { key: "sync.topic.acls.enabled", label: "Sync Topic ACLs Enabled", required: false },
  {
    key: "replication.policy.class",
    label: "Replication Policy Class",
    required: false,
  },
];

const flatJsonOptionalFields: FieldDefinition[] = [
  { key: "transforms.jsonFlatten.delimiter", label: "Flat JSON Delimiter", required: false },
  { key: "transforms.jsonFlatten.add.fields", label: "Flat JSON Add Fields", required: false },
  { key: "transforms.jsonFlatten.delete.handling.mode", label: "Flat JSON Delete Handling Mode", required: false },
  { key: "transforms.jsonFlatten.drop.tombstones", label: "Flat JSON Drop Tombstones", required: false },
  { key: "transforms.jsonFlatten.unwrap.debezium", label: "Flat JSON Unwrap Debezium", required: false },
  { key: "transforms.jsonFlatten.type", label: "Flat JSON Transform Type", required: false },
];

const FLAT_JSON_TRANSFORM_ALIAS = "jsonFlatten";
const FLAT_JSON_TRANSFORM_TYPE = "com.cdc.connect.transforms.JsonDebeziumFlatten$Value";

const flatJsonConfigKeys = new Set([
  "transforms.jsonFlatten.type",
  "transforms.jsonFlatten.delimiter",
  "transforms.jsonFlatten.unwrap.debezium",
  "transforms.jsonFlatten.add.fields",
  "transforms.jsonFlatten.drop.tombstones",
  "transforms.jsonFlatten.delete.handling.mode",
  "value.converter.schemas.enable",
]);

const flatJsonDefaults: Record<string, string> = {
  transforms: FLAT_JSON_TRANSFORM_ALIAS,
  "transforms.jsonFlatten.type": FLAT_JSON_TRANSFORM_TYPE,
  "transforms.jsonFlatten.delimiter": "_",
  "transforms.jsonFlatten.unwrap.debezium": "true",
  "transforms.jsonFlatten.add.fields": "op",
  "transforms.jsonFlatten.drop.tombstones": "true",
  "transforms.jsonFlatten.delete.handling.mode": "rewrite",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false",
};

const defaultConfig: Record<string, string> = {
  name: "mirror-source-connector",
  "connector.class": "org.apache.kafka.connect.mirror.MirrorSourceConnector",
  "tasks.max": "1",
  "source.cluster.alias": "source",
  "target.cluster.alias": "sink",
  "source.cluster.bootstrap.servers": "kafka:19092",
  "target.cluster.bootstrap.servers": "kafka-sink:29093",
  topics: "sample.TestDatabase.dbo.orders",
  "key.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
  "value.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
  "emit.heartbeats.enabled": "true",
  "refresh.topics.enabled": "true",
  "refresh.topics.interval.seconds": "30",
  "sync.topic.configs.enabled": "true",
  "sync.topic.acls.enabled": "false",
  "replication.policy.class": "org.apache.kafka.connect.mirror.IdentityReplicationPolicy",
};

const securityProtocols: SecurityProtocol[] = ["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"];
const saslMechanisms: SaslMechanism[] = ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"];
const credentialInputModes: CredentialInputMode[] = ["raw", "config_provider"];
const defaultClusterSecurity: ClusterSecurityConfig = {
  securityProtocol: "PLAINTEXT",
  credentialInputMode: "raw",
  saslMechanism: "PLAIN",
  saslUsername: "",
  saslPassword: "",
  saslJaasConfig: "",
  saslJaasConfigReference: "",
  sslTruststoreLocation: "",
  sslTruststorePassword: "",
  sslTruststorePasswordReference: "",
  sslTruststoreType: "JKS",
  sslKeystoreLocation: "",
  sslKeystorePassword: "",
  sslKeystorePasswordReference: "",
  sslKeyPassword: "",
  sslKeyPasswordReference: "",
  sslKeystoreType: "JKS",
  sslEndpointIdentificationAlgorithm: "https",
};

const kafkaSecurityConfigSuffixes = [
  "security.protocol",
  "sasl.mechanism",
  "sasl.jaas.config",
  "ssl.truststore.location",
  "ssl.truststore.password",
  "ssl.truststore.type",
  "ssl.keystore.location",
  "ssl.keystore.password",
  "ssl.key.password",
  "ssl.keystore.type",
  "ssl.endpoint.identification.algorithm",
];

const kafkaSecurityConfigKeys = ["source", "target"].flatMap((cluster) =>
  kafkaSecurityConfigSuffixes.map((suffix) => `${cluster}.cluster.${suffix}`)
);

const detectOutputFormat = (values?: Record<string, string>): OutputFormat => {
  const transforms = (values?.transforms || "").toLowerCase();
  const flattenType = (values?.["transforms.jsonFlatten.type"] || "").toLowerCase();

  if (
    transforms.split(",").map((item) => item.trim()).includes(FLAT_JSON_TRANSFORM_ALIAS.toLowerCase()) ||
    flattenType.includes("jsondebeziumflatten")
  ) {
    return "flat";
  }

  return "normal";
};

const removeTransformAlias = (value: string, alias: string) =>
  value
    .split(",")
    .map((item) => item.trim())
    .filter((item) => item && item !== alias)
    .join(",");

const buildOutputFormatConfig = (config: Record<string, string>, outputFormat: OutputFormat) => {
  const nextConfig = { ...config };

  if (outputFormat === "flat") {
    const userFlatValues = Object.fromEntries(
      Object.entries(nextConfig).filter(([key, value]) => flatJsonConfigKeys.has(key) && value.trim() !== "")
    );

    return {
      ...nextConfig,
      ...flatJsonDefaults,
      ...userFlatValues,
    };
  }

  Object.keys(nextConfig)
    .filter((key) => key.startsWith("transforms.jsonFlatten.") || flatJsonConfigKeys.has(key))
    .forEach((key) => {
      delete nextConfig[key];
    });

  const remainingTransforms = removeTransformAlias(nextConfig.transforms || "", FLAT_JSON_TRANSFORM_ALIAS);
  if (remainingTransforms) {
    nextConfig.transforms = remainingTransforms;
  } else {
    delete nextConfig.transforms;
  }

  nextConfig["value.converter"] = defaultConfig["value.converter"];
  return nextConfig;
};

const parseJaasField = (jaasConfig: string, field: "username" | "password") => {
  const match = jaasConfig.match(new RegExp(`${field}=\\"([^\\"]*)\\"`));
  return match?.[1] || "";
};

const normalizeSecurityProtocol = (value?: string): SecurityProtocol => {
  const normalized = (value || "PLAINTEXT").trim().toUpperCase();
  return securityProtocols.includes(normalized as SecurityProtocol)
    ? (normalized as SecurityProtocol)
    : "PLAINTEXT";
};

const normalizeSaslMechanism = (value?: string): SaslMechanism => {
  const normalized = (value || "PLAIN").trim().toUpperCase();
  return saslMechanisms.includes(normalized as SaslMechanism)
    ? (normalized as SaslMechanism)
    : "PLAIN";
};

const isConfigProviderReference = (value?: string) => {
  const trimmed = (value || "").trim();
  return trimmed.startsWith("${") && trimmed.endsWith("}");
};

const detectCredentialInputMode = (...values: string[]): CredentialInputMode =>
  values.some(isConfigProviderReference) ? "config_provider" : "raw";

const credentialValue = (security: ClusterSecurityConfig, rawValue: string, referenceValue: string) => (
  security.credentialInputMode === "config_provider" ? referenceValue : rawValue
).trim();

const secretReferencePlaceholder = (cluster: "source" | "target", key: string) =>
  `\${file:/kafka/secrets/${cluster}.properties:${key}}`;

const storeUploadKey = (cluster: "source" | "target", storeKind: StoreKind): StoreUploadKey =>
  `${cluster}-${storeKind}` as StoreUploadKey;

const storeKindLabel = (storeKind: StoreKind) => storeKind === "truststore" ? "Truststore" : "Keystore";

const isSaslProtocol = (protocol: SecurityProtocol) => protocol === "SASL_PLAINTEXT" || protocol === "SASL_SSL";
const isSslProtocol = (protocol: SecurityProtocol) => protocol === "SSL" || protocol === "SASL_SSL";

const clusterKey = (cluster: "source" | "target", suffix: string) => `${cluster}.cluster.${suffix}`;

const createInitialClusterSecurity = (
  cluster: "source" | "target",
  values?: Record<string, string>
): ClusterSecurityConfig => {
  const jaasConfig = values?.[clusterKey(cluster, "sasl.jaas.config")] || "";
  const truststorePassword = values?.[clusterKey(cluster, "ssl.truststore.password")] || "";
  const keystorePassword = values?.[clusterKey(cluster, "ssl.keystore.password")] || "";
  const keyPassword = values?.[clusterKey(cluster, "ssl.key.password")] || "";
  const credentialInputMode = detectCredentialInputMode(
    jaasConfig,
    truststorePassword,
    keystorePassword,
    keyPassword
  );

  return {
    ...defaultClusterSecurity,
    securityProtocol: normalizeSecurityProtocol(values?.[clusterKey(cluster, "security.protocol")]),
    credentialInputMode,
    saslMechanism: normalizeSaslMechanism(values?.[clusterKey(cluster, "sasl.mechanism")]),
    saslUsername: credentialInputMode === "raw" ? parseJaasField(jaasConfig, "username") : "",
    saslPassword: credentialInputMode === "raw" ? parseJaasField(jaasConfig, "password") : "",
    saslJaasConfig: credentialInputMode === "raw" ? jaasConfig : "",
    saslJaasConfigReference: isConfigProviderReference(jaasConfig) ? jaasConfig : "",
    sslTruststoreLocation: values?.[clusterKey(cluster, "ssl.truststore.location")] || "",
    sslTruststorePassword: isConfigProviderReference(truststorePassword) ? "" : truststorePassword,
    sslTruststorePasswordReference: isConfigProviderReference(truststorePassword) ? truststorePassword : "",
    sslTruststoreType: values?.[clusterKey(cluster, "ssl.truststore.type")] || "JKS",
    sslKeystoreLocation: values?.[clusterKey(cluster, "ssl.keystore.location")] || "",
    sslKeystorePassword: isConfigProviderReference(keystorePassword) ? "" : keystorePassword,
    sslKeystorePasswordReference: isConfigProviderReference(keystorePassword) ? keystorePassword : "",
    sslKeyPassword: isConfigProviderReference(keyPassword) ? "" : keyPassword,
    sslKeyPasswordReference: isConfigProviderReference(keyPassword) ? keyPassword : "",
    sslKeystoreType: values?.[clusterKey(cluster, "ssl.keystore.type")] || "JKS",
    sslEndpointIdentificationAlgorithm: values?.[clusterKey(cluster, "ssl.endpoint.identification.algorithm")] || "https",
  };
};

const buildSaslJaasConfig = (security: ClusterSecurityConfig) => {
  if (security.credentialInputMode === "config_provider") {
    return security.saslJaasConfigReference.trim();
  }

  if (security.saslJaasConfig.trim()) {
    return security.saslJaasConfig.trim();
  }

  const loginModule = security.saslMechanism === "PLAIN"
    ? "org.apache.kafka.common.security.plain.PlainLoginModule"
    : "org.apache.kafka.common.security.scram.ScramLoginModule";

  return `${loginModule} required username="${security.saslUsername}" password="${security.saslPassword}";`;
};

const buildClusterSecurityConfig = (
  cluster: "source" | "target",
  security: ClusterSecurityConfig
): Record<string, string> => {
  if (security.securityProtocol === "PLAINTEXT") return {};

  const config: Record<string, string> = {
    [clusterKey(cluster, "security.protocol")]: security.securityProtocol,
  };

  if (isSaslProtocol(security.securityProtocol)) {
    config[clusterKey(cluster, "sasl.mechanism")] = security.saslMechanism;
    config[clusterKey(cluster, "sasl.jaas.config")] = buildSaslJaasConfig(security);
  }

  if (isSslProtocol(security.securityProtocol)) {
    const sslFields: Array<[string, string]> = [
      ["ssl.truststore.location", security.sslTruststoreLocation],
      ["ssl.truststore.password", credentialValue(
        security,
        security.sslTruststorePassword,
        security.sslTruststorePasswordReference
      )],
      ["ssl.truststore.type", security.sslTruststoreType],
      ["ssl.keystore.location", security.sslKeystoreLocation],
      ["ssl.keystore.password", credentialValue(
        security,
        security.sslKeystorePassword,
        security.sslKeystorePasswordReference
      )],
      ["ssl.key.password", credentialValue(
        security,
        security.sslKeyPassword,
        security.sslKeyPasswordReference
      )],
      ["ssl.keystore.type", security.sslKeystoreType],
      ["ssl.endpoint.identification.algorithm", security.sslEndpointIdentificationAlgorithm],
    ];

    sslFields.forEach(([suffix, value]) => {
      if (value.trim()) config[clusterKey(cluster, suffix)] = value.trim();
    });
  }

  return config;
};

const buildKafkaSecurityConfig = (
  config: Record<string, string>,
  sourceSecurity: ClusterSecurityConfig,
  targetSecurity: ClusterSecurityConfig
) => {
  const nextConfig = { ...config };
  kafkaSecurityConfigKeys.forEach((key) => delete nextConfig[key]);

  return {
    ...nextConfig,
    ...buildClusterSecurityConfig("source", sourceSecurity),
    ...buildClusterSecurityConfig("target", targetSecurity),
  };
};

const normalizeConnectUrl = (hostPort: string) => {
  const trimmed = hostPort.trim();
  if (!trimmed) return "";
  if (trimmed.startsWith("http://") || trimmed.startsWith("https://")) {
    return trimmed.replace(/\/$/, "");
  }
  return `http://${trimmed.replace(/\/$/, "")}`;
};

const isValidHost = (value: string) => {
  const host = value.trim();
  if (!host) return false;

  const ipv4Pattern = /^(25[0-5]|2[0-4]\d|1?\d?\d)(\.(25[0-5]|2[0-4]\d|1?\d?\d)){3}$/;
  const domainPattern = /^(?=.{1,253}$)(localhost|([a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?\.)+[a-zA-Z]{2,63})$/;

  return ipv4Pattern.test(host) || domainPattern.test(host);
};

const isValidPort = (value: string) => {
  const portNum = Number(value.trim());
  return Number.isInteger(portNum) && portNum >= 1 && portNum <= 65535;
};

const connectorsApiUrl = (path: string, hostPort: string) => {
  const connectUrl = normalizeConnectUrl(hostPort);
  const separator = apiUrl(path).includes("?") ? "&" : "?";
  return `${apiUrl(path)}${separator}connect_url=${encodeURIComponent(connectUrl)}`;
};

const connectorPluginCheckApiUrl = (hostPort: string) => {
  const params = new URLSearchParams({
    connect_url: normalizeConnectUrl(hostPort),
    class_name: FLAT_JSON_TRANSFORM_TYPE,
  });
  return `${apiUrl("/connectors/plugin-check")}?${params.toString()}`;
};

const flatPluginStatusClassName = (status: FlatPluginStatus) => {
  if (status === "available") return "text-emerald-600";
  if (status === "missing" || status === "error") return "text-destructive";
  return "text-muted-foreground";
};

const normalizeTopicsValue = (value: string) => value.replace(/\\\./g, ".");

const emptyByDefaultFields = new Set([
  "name",
  "source.cluster.bootstrap.servers",
  "target.cluster.bootstrap.servers",
  "topics",
]);

export function KafkaSinkConfigurationForm({
  connectHostPort,
  onSuccess,
  onConnectHostPortChange,
  mode = "add",
  connectorName,
  initialValues,
}: KafkaSinkConfigurationFormProps) {
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [isOptionalOpen, setIsOptionalOpen] = useState(false);
  const [isConnectorClassEditable, setIsConnectorClassEditable] = useState(false);
  const [connectIp, setConnectIp] = useState(() => {
    if (mode !== "edit") return "";
    const cleaned = connectHostPort
      .replace(/^https?:\/\//, "")
      .replace(/\/$/, "");
    return cleaned.split(":")[0] || "";
  });
  const [connectPort, setConnectPort] = useState(() => {
    if (mode !== "edit") return "";
    const cleaned = connectHostPort
      .replace(/^https?:\/\//, "")
      .replace(/\/$/, "");
    return cleaned.split(":")[1] || "";
  });
  const [sinkTargetName, setSinkTargetName] = useState(() => (mode === "edit" ? connectorName || "" : ""));
  const [outputFormat, setOutputFormat] = useState<OutputFormat>(() => detectOutputFormat(initialValues));
  const [flatPluginStatus, setFlatPluginStatus] = useState<FlatPluginStatus>("idle");
  const [flatPluginMessage, setFlatPluginMessage] = useState("");
  const [sourceSecurity, setSourceSecurity] = useState<ClusterSecurityConfig>(() =>
    createInitialClusterSecurity("source", initialValues)
  );
  const [targetSecurity, setTargetSecurity] = useState<ClusterSecurityConfig>(() =>
    createInitialClusterSecurity("target", initialValues)
  );
  const [storeUploads, setStoreUploads] = useState<Partial<Record<StoreUploadKey, StoreUploadState>>>({});

  const allKnownFieldKeys = useMemo(
    () => new Set(["name", ...Object.keys(defaultConfig), ...Object.keys(flatJsonDefaults), ...kafkaSecurityConfigKeys]),
    []
  );

  const preservedConfig = useMemo(() => {
    if (!initialValues) return {} as Record<string, string>;

    return Object.fromEntries(
      Object.entries(initialValues)
        .filter(([key, value]) => !allKnownFieldKeys.has(key) && `${value}`.trim() !== "")
        .map(([key, value]) => [key, `${value}`])
    );
  }, [allKnownFieldKeys, initialValues]);

  const [config, setConfig] = useState<Record<string, string>>(() => ({
    ...defaultConfig,
    ...(detectOutputFormat(initialValues) === "flat" ? flatJsonDefaults : {}),
    ...initialValues,
    ...(mode === "add"
      ? Object.fromEntries([...emptyByDefaultFields].map((key) => [key, ""]))
      : {}),
    topics: normalizeTopicsValue(
      mode === "add"
        ? initialValues?.topics ?? ""
        : initialValues?.topics ?? defaultConfig.topics
    ),
  }));

  const handleChange = (key: string, value: string) => {
    setConfig((prev) => ({
      ...prev,
      [key]: key === "topics" ? normalizeTopicsValue(value) : value,
    }));
  };

  const handleOutputFormatChange = (value: OutputFormat) => {
    setOutputFormat(value);
    setFlatPluginStatus("idle");
    setFlatPluginMessage("");
    setConfig((prev) =>
      value === "flat"
        ? { ...prev, ...flatJsonDefaults }
        : buildOutputFormatConfig(prev, "normal")
    );
  };

  const checkFlatJsonPlugin = async (hostPort: string) => {
    try {
      setFlatPluginStatus("checking");
      setFlatPluginMessage("Mengecek plugin Flat JSON di Kafka Connect target...");

      const response = await fetch(connectorPluginCheckApiUrl(hostPort));
      if (!response.ok) {
        const errorData = await response.json().catch(() => null);
        const errorMessage = errorData?.detail || "Gagal mengecek plugin Flat JSON";
        throw new Error(typeof errorMessage === "string" ? errorMessage : JSON.stringify(errorMessage));
      }

      const data = await response.json();
      if (data?.available) {
        setFlatPluginStatus("available");
        setFlatPluginMessage("Plugin Flat JSON tersedia di Kafka Connect target.");
        return true;
      }

      setFlatPluginStatus("missing");
      setFlatPluginMessage(
        "Plugin Flat JSON belum tersedia di Kafka Connect target. Install plugin, atau gunakan Add Source Flat JSON Configuration lalu pilih Source/Normal di Sink Kafka."
      );
      return false;
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      setFlatPluginStatus("error");
      setFlatPluginMessage(message);
      return false;
    }
  };

  const updateClusterSecurity = (
    cluster: "source" | "target",
    key: keyof ClusterSecurityConfig,
    value: string
  ) => {
    const setter = cluster === "source" ? setSourceSecurity : setTargetSecurity;
    setter((prev) => ({
      ...prev,
      [key]: value,
    }));
  };

  const updateStoreUploadFile = (cluster: "source" | "target", storeKind: StoreKind, file?: File) => {
    const key = storeUploadKey(cluster, storeKind);
    setStoreUploads((prev) => ({
      ...prev,
      [key]: {
        ...prev[key],
        file,
        uploading: prev[key]?.uploading ?? false,
      },
    }));
  };

  const setStoreUploadLoading = (key: StoreUploadKey, uploading: boolean) => {
    setStoreUploads((prev) => ({
      ...prev,
      [key]: {
        ...prev[key],
        uploading,
      },
    }));
  };

  const uploadStoreFile = async (
    cluster: "source" | "target",
    storeKind: StoreKind,
    locationKey: StoreLocationKey
  ) => {
    const key = storeUploadKey(cluster, storeKind);
    const selectedFile = storeUploads[key]?.file;
    const label = storeKindLabel(storeKind);

    if (!selectedFile) {
      toast.error(`Pilih file ${label} terlebih dahulu`);
      return;
    }

    try {
      setStoreUploadLoading(key, true);
      const formData = new FormData();
      formData.append("file", selectedFile);
      formData.append("cluster", cluster);
      formData.append("store_kind", storeKind);

      const response = await fetch(apiUrl("/connectors/secrets/upload"), {
        method: "POST",
        body: formData,
      });
      const data: SecretUploadResponse = await response.json().catch(() => ({}));

      if (!response.ok) {
        const detail = data?.detail;
        const message = typeof detail === "string"
          ? detail
          : `Gagal upload ${label}`;
        throw new Error(message);
      }

      if (!data?.connectPath) {
        throw new Error("Response upload tidak memiliki connectPath");
      }

      updateClusterSecurity(cluster, locationKey, data.connectPath);
      toast.success(`${label} berhasil di-upload dan path Kafka Connect sudah diisi`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : `Gagal upload ${label}`);
    } finally {
      setStoreUploadLoading(key, false);
    }
  };

  const validateClusterSecurity = (clusterLabel: string, security: ClusterSecurityConfig) => {
    const useConfigProvider = security.credentialInputMode === "config_provider";

    if (isSaslProtocol(security.securityProtocol)) {
      if (!security.saslMechanism.trim()) {
        toast.error(`${clusterLabel} SASL mechanism wajib diisi`);
        return false;
      }

      if (useConfigProvider) {
        if (!security.saslJaasConfigReference.trim()) {
          toast.error(`${clusterLabel} SASL JAAS ConfigProvider reference wajib diisi`);
          return false;
        }
      } else if (!security.saslJaasConfig.trim() && (!security.saslUsername.trim() || !security.saslPassword.trim())) {
        toast.error(`${clusterLabel} SASL wajib memiliki JAAS config atau username/password`);
        return false;
      }
    }

    if (isSslProtocol(security.securityProtocol)) {
      if (!security.sslTruststoreLocation.trim()) {
        toast.error(`${clusterLabel} SSL truststore location wajib diisi`);
        return false;
      }

      if (useConfigProvider) {
        if (!security.sslTruststorePasswordReference.trim()) {
          toast.error(`${clusterLabel} SSL truststore password ConfigProvider reference wajib diisi`);
          return false;
        }
      } else if (!security.sslTruststorePassword.trim()) {
        toast.error(`${clusterLabel} SSL truststore password wajib diisi`);
        return false;
      }

      if (!security.sslTruststoreType.trim()) {
        toast.error(`${clusterLabel} SSL truststore type wajib diisi`);
        return false;
      }
    }

    return true;
  };

  const renderSecurityInput = (
    cluster: "source" | "target",
    security: ClusterSecurityConfig,
    key: keyof ClusterSecurityConfig,
    label: string,
    type: "text" | "password" = "text",
    placeholder?: string
  ) => (
    <div>
      <Label className="text-xs font-medium text-muted-foreground font-mono">{label}</Label>
      <Input
        type={type}
        className="mt-1 bg-background font-mono text-sm"
        value={`${security[key]}`}
        onChange={(event) => updateClusterSecurity(cluster, key, event.target.value)}
        placeholder={placeholder}
      />
    </div>
  );

  const renderStoreLocationInput = (
    cluster: "source" | "target",
    security: ClusterSecurityConfig,
    key: StoreLocationKey,
    label: string,
    storeKind: StoreKind,
    placeholder: string
  ) => {
    const uploadKey = storeUploadKey(cluster, storeKind);
    const uploadState = storeUploads[uploadKey];
    const selectedFile = uploadState?.file;
    const isUploading = uploadState?.uploading ?? false;
    const uploadLabel = storeKindLabel(storeKind);

    return (
      <div className="md:col-span-2">
        <Label className="text-xs font-medium text-muted-foreground font-mono">{label}</Label>
        <Input
          type="text"
          className="mt-1 bg-background font-mono text-sm"
          value={`${security[key]}`}
          onChange={(event) => updateClusterSecurity(cluster, key, event.target.value)}
          placeholder={placeholder}
        />
        <div className="mt-2 rounded-md border border-dashed border-border/70 bg-background/60 p-2">
          <div className="flex flex-col gap-2 md:flex-row md:items-center">
            <Input
              type="file"
              accept=".jks,.p12,.pfx,.pem,.crt,.cer"
              className="bg-background text-xs"
              disabled={isUploading}
              onChange={(event) => updateStoreUploadFile(cluster, storeKind, event.target.files?.[0])}
            />
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="shrink-0"
              disabled={isUploading || !selectedFile}
              onClick={() => uploadStoreFile(cluster, storeKind, key)}
            >
              <Upload className="mr-2 h-4 w-4" />
              {isUploading ? "Uploading..." : `Upload ${uploadLabel}`}
            </Button>
          </div>
          <p className="mt-1 text-[11px] leading-4 text-muted-foreground">
            Upload optional. Manual path tetap bisa dipakai dan diedit. Upload hanya mengisi path Kafka Connect, tidak mengubah password/raw/reference.
          </p>
          {selectedFile ? (
            <p className="mt-1 text-[11px] leading-4 text-muted-foreground">
              File dipilih: <span className="font-mono">{selectedFile.name}</span>
            </p>
          ) : null}
        </div>
      </div>
    );
  };

  const renderSecuritySection = (
    cluster: "source" | "target",
    title: string,
    security: ClusterSecurityConfig
  ) => (
    <div className="rounded-md border border-border/70 bg-muted/10 p-3">
      <div className="mb-3">
        <Tooltip>
          <TooltipTrigger asChild>
            <Label className="text-xs font-semibold text-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
              {title}
            </Label>
          </TooltipTrigger>
          <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
            {kafkaSinkFieldHoverDocs.securityProtocol}
          </TooltipContent>
        </Tooltip>
        <p className="mt-1 text-xs text-muted-foreground">
          Default PLAINTEXT tidak mengirim config keamanan. Path JKS harus path di Kafka Connect target/container; mount file dulu sebelum dipakai.
        </p>
      </div>

      <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
        <div>
          <Label className="text-xs font-medium text-muted-foreground font-mono">Security Protocol</Label>
          <Select
            value={security.securityProtocol}
            onValueChange={(value) => updateClusterSecurity(cluster, "securityProtocol", value)}
          >
            <SelectTrigger className="mt-1 bg-background font-mono text-sm">
              <SelectValue placeholder="Security protocol" />
            </SelectTrigger>
            <SelectContent>
              {securityProtocols.map((protocol) => (
                <SelectItem key={`${cluster}-${protocol}`} value={protocol}>{protocol}</SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>

        {security.securityProtocol !== "PLAINTEXT" ? (
          <div>
            <Tooltip>
              <TooltipTrigger asChild>
                <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                  Credential Input Mode
                </Label>
              </TooltipTrigger>
              <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
                {kafkaSinkFieldHoverDocs.credentialInputMode}
              </TooltipContent>
            </Tooltip>
            <Select
              value={security.credentialInputMode}
              onValueChange={(value) => updateClusterSecurity(cluster, "credentialInputMode", value)}
            >
              <SelectTrigger className="mt-1 bg-background font-mono text-sm">
                <SelectValue placeholder="Credential input mode" />
              </SelectTrigger>
              <SelectContent>
                {credentialInputModes.map((inputMode) => (
                  <SelectItem key={`${cluster}-${inputMode}`} value={inputMode}>
                    {inputMode === "raw" ? "Raw Value" : "ConfigProvider Reference"}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            <p className="mt-1 text-[11px] leading-4 text-muted-foreground">
              ConfigProvider mengirim reference saja, misal {secretReferencePlaceholder(cluster, "sasl.jaas.config")}. Kafka Connect harus enable file provider.
            </p>
          </div>
        ) : null}

        {isSaslProtocol(security.securityProtocol) ? (
          <div>
            <Label className="text-xs font-medium text-muted-foreground font-mono">SASL Mechanism</Label>
            <Select
              value={security.saslMechanism}
              onValueChange={(value) => updateClusterSecurity(cluster, "saslMechanism", value)}
            >
              <SelectTrigger className="mt-1 bg-background font-mono text-sm">
                <SelectValue placeholder="SASL mechanism" />
              </SelectTrigger>
              <SelectContent>
                {saslMechanisms.map((mechanism) => (
                  <SelectItem key={`${cluster}-${mechanism}`} value={mechanism}>{mechanism}</SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        ) : null}

        {isSaslProtocol(security.securityProtocol) ? (
          security.credentialInputMode === "config_provider" ? (
            <div className="md:col-span-2">
              {renderSecurityInput(
                cluster,
                security,
                "saslJaasConfigReference",
                "SASL JAAS Config Reference",
                "text",
                secretReferencePlaceholder(cluster, "sasl.jaas.config")
              )}
            </div>
          ) : (
            <>
              {renderSecurityInput(cluster, security, "saslUsername", "SASL Username", "text", "user")}
              {renderSecurityInput(cluster, security, "saslPassword", "SASL Password", "password", "password")}
              <div className="md:col-span-2">
                {renderSecurityInput(
                  cluster,
                  security,
                  "saslJaasConfig",
                  "SASL JAAS Config (advanced/manual)",
                  "password",
                  "Kosongkan untuk auto-generate dari username/password"
                )}
              </div>
            </>
          )
        ) : null}

        {isSslProtocol(security.securityProtocol) ? (
          <>
            {renderStoreLocationInput(
              cluster,
              security,
              "sslTruststoreLocation",
              "SSL Truststore Location",
              "truststore",
              "/kafka/secrets/truststore.jks"
            )}
            {security.credentialInputMode === "config_provider"
              ? renderSecurityInput(
                cluster,
                security,
                "sslTruststorePasswordReference",
                "SSL Truststore Password Reference",
                "text",
                secretReferencePlaceholder(cluster, "truststore.password")
              )
              : renderSecurityInput(cluster, security, "sslTruststorePassword", "SSL Truststore Password", "password", "changeit")}
            {renderSecurityInput(cluster, security, "sslTruststoreType", "SSL Truststore Type", "text", "JKS")}
            {renderStoreLocationInput(
              cluster,
              security,
              "sslKeystoreLocation",
              "SSL Keystore Location",
              "keystore",
              "/kafka/secrets/keystore.jks"
            )}
            {security.credentialInputMode === "config_provider"
              ? renderSecurityInput(
                cluster,
                security,
                "sslKeystorePasswordReference",
                "SSL Keystore Password Reference",
                "text",
                secretReferencePlaceholder(cluster, "keystore.password")
              )
              : renderSecurityInput(cluster, security, "sslKeystorePassword", "SSL Keystore Password", "password", "changeit")}
            {security.credentialInputMode === "config_provider"
              ? renderSecurityInput(
                cluster,
                security,
                "sslKeyPasswordReference",
                "SSL Key Password Reference",
                "text",
                secretReferencePlaceholder(cluster, "key.password")
              )
              : renderSecurityInput(cluster, security, "sslKeyPassword", "SSL Key Password", "password", "changeit")}
            {renderSecurityInput(cluster, security, "sslKeystoreType", "SSL Keystore Type", "text", "JKS")}
            {renderSecurityInput(cluster, security, "sslEndpointIdentificationAlgorithm", "SSL Endpoint Identification Algorithm", "text", "https")}
          </>
        ) : null}
      </div>
    </div>
  );

  const renderField = (field: FieldDefinition) => {
    const value = config[field.key] ?? "";
    const placeholder = defaultConfig[field.key] || flatJsonDefaults[field.key] || `Enter ${field.key}`;
    const hoverDoc = kafkaSinkFieldHoverDocs[field.key] || `Parameter mirror Kafka untuk field ${field.key}.`;

    return (
      <div key={field.key}>
        <Tooltip>
          <TooltipTrigger asChild>
            <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
              {field.label}
              {field.required ? " *" : ""}
            </Label>
          </TooltipTrigger>
          <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
            {hoverDoc}
          </TooltipContent>
        </Tooltip>
        <Input
          type={field.type ?? "text"}
          className="mt-1 bg-background font-mono text-sm"
          value={value}
          onChange={(e) => handleChange(field.key, e.target.value)}
          placeholder={placeholder}
          disabled={
            (mode === "edit" && field.key === "name") ||
            (field.key === "connector.class" && !isConnectorClassEditable)
          }
        />
        {field.key === "connector.class" ? (
          <div className="mt-1 flex justify-end">
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="h-7 px-2 text-[11px] text-muted-foreground hover:bg-primary/10 hover:text-primary"
              onClick={() => setIsConnectorClassEditable((prev) => !prev)}
            >
              {isConnectorClassEditable ? (
                <Unlock className="mr-1 h-3.5 w-3.5" />
              ) : (
                <Lock className="mr-1 h-3.5 w-3.5" />
              )}
              {isConnectorClassEditable ? "Kunci Jenis Connector" : "Buka Kunci Jenis Connector"}
            </Button>
          </div>
        ) : null}
      </div>
    );
  };

  const visibleOptionalFields = outputFormat === "flat"
    ? [...optionalFields, ...flatJsonOptionalFields]
    : optionalFields;

  const handleSubmit = async () => {
    if (!sinkTargetName.trim()) {
      toast.error("Nama sink target wajib diisi");
      return;
    }

    const hostPort = `${connectIp.trim()}:${connectPort.trim()}`;
    const connectUrl = normalizeConnectUrl(hostPort);

    const missingField = essentialFields.find((field) => !(config[field.key] || "").trim());
    if (missingField) {
      toast.error(`Field wajib belum diisi: ${missingField.label}`);
      return;
    }

    if (!connectUrl) {
      toast.error("IP Address:Port Kafka Connect wajib diisi");
      return;
    }

    if (!isValidHost(connectIp)) {
      toast.error("IP/Host Kafka Connect tidak valid");
      return;
    }

    if (!isValidPort(connectPort)) {
      toast.error("Port Kafka Connect harus 1-65535");
      return;
    }

    const connectorNameFromForm = config.name.trim();
    const targetConnectorName =
      mode === "edit"
        ? (connectorName || connectorNameFromForm).trim()
        : connectorNameFromForm;

    if (mode === "edit" && !targetConnectorName) {
      toast.error("Nama connector untuk edit tidak valid");
      return;
    }

    if (!validateClusterSecurity("Source Kafka", sourceSecurity) || !validateClusterSecurity("Target Kafka", targetSecurity)) {
      return;
    }

    const submissionConfig = buildKafkaSecurityConfig(
      buildOutputFormatConfig(config, outputFormat),
      sourceSecurity,
      targetSecurity
    );

    const payload = {
      name: targetConnectorName,
      config: Object.fromEntries(
        [...Object.entries(preservedConfig), ...Object.entries(defaultConfig), ...Object.entries(submissionConfig)].filter(
          ([key, value]) => key !== "name" && value.trim() !== ""
        )
      ),
    };

    try {
      setIsSubmitting(true);
      if (outputFormat === "flat") {
        const pluginAvailable = await checkFlatJsonPlugin(hostPort);
        if (!pluginAvailable) {
          toast.error("Flat JSON belum bisa dipakai di Kafka Connect target ini");
          return;
        }
      }

      if (mode === "add") {
        const sinkRegistryResponse = await fetch(apiUrl("/sink-targets"), {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
          },
          body: JSON.stringify({
            name: sinkTargetName.trim(),
            deploymentMode: "managed_connect" satisfies DeploymentMode,
            connectUrl,
            bootstrapServers: payload.config["target.cluster.bootstrap.servers"]?.trim() || null,
            description: `Sink Kafka managed via ${connectUrl}`,
            outputFormat,
            isActive: true,
          }),
        });

        if (!sinkRegistryResponse.ok) {
          const errorData = await sinkRegistryResponse.json().catch(() => null);
          const errorMessage = errorData?.detail || "Gagal mendaftarkan sink target";
          throw new Error(typeof errorMessage === "string" ? errorMessage : JSON.stringify(errorMessage));
        }
      }

      const requestConfig =
        mode === "edit"
          ? {
              url: connectorsApiUrl(
                `/connectors/${encodeURIComponent(targetConnectorName)}/config`,
                hostPort
              ),
              method: "PUT",
              body: JSON.stringify({ config: payload.config }),
            }
          : {
              url: connectorsApiUrl("/connectors", hostPort),
              method: "POST",
              body: JSON.stringify(payload),
            };

      const response = await fetch(requestConfig.url, {
        method: requestConfig.method,
        headers: {
          "Content-Type": "application/json",
        },
        body: requestConfig.body,
      });

      if (!response.ok) {
        const errorData = await response.json().catch(() => null);
        const errorMessage =
          errorData?.detail?.message ||
          errorData?.detail ||
          (mode === "edit" ? "Gagal memperbarui connector" : "Gagal menambahkan connector");
        throw new Error(typeof errorMessage === "string" ? errorMessage : JSON.stringify(errorMessage));
      }

      toast.success(
        mode === "edit"
          ? `Connector ${targetConnectorName} berhasil diperbarui`
          : `Connector ${targetConnectorName} berhasil ditambahkan`
      );
      onConnectHostPortChange?.(hostPort);
      onSuccess?.(hostPort);
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      toast.error(
        mode === "edit"
          ? `Gagal memperbarui connector: ${message}`
          : `Gagal menambahkan connector: ${message}`
      );
    } finally {
      setIsSubmitting(false);
    }
  };

  return (
    <div className="rounded-lg border border-border bg-card p-5">
      <div className="mb-4 flex items-center gap-2">
        <div className="flex h-8 w-8 items-center justify-center rounded-md bg-primary/10 text-primary">
          <Settings className="h-4 w-4" />
        </div>
        <div>
          <h3 className="font-semibold text-foreground">{mode === "edit" ? "Edit" : "Add"} Sink Kafka Configuration</h3>
          <p className="text-xs text-muted-foreground">Konfigurasi MirrorSourceConnector untuk sink Kafka</p>
        </div>
      </div>

      <ScrollArea className="h-[420px] pr-3">
        <div className="space-y-3">
          {mode === "add" ? (
            <div>
              <Tooltip>
                <TooltipTrigger asChild>
                  <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                    Nama Sink Target *
                  </Label>
                </TooltipTrigger>
                <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
                  {kafkaSinkFieldHoverDocs.sinkTargetName}
                </TooltipContent>
              </Tooltip>
              <Input
                type="text"
                className="mt-1 bg-background font-mono text-sm"
                value={sinkTargetName}
                onChange={(e) => setSinkTargetName(e.target.value)}
                placeholder="sink-kafka-production"
              />
            </div>
          ) : null}

          {mode === "add" ? (
            <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
              <div>
                <Tooltip>
                  <TooltipTrigger asChild>
                    <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                      IP Kafka Connect *
                    </Label>
                  </TooltipTrigger>
                  <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
                    Endpoint host Kafka Connect yang menjalankan MirrorSourceConnector.
                  </TooltipContent>
                </Tooltip>
                <Input
                  type="text"
                  className="mt-1 bg-background font-mono text-sm"
                  value={connectIp}
                  onChange={(e) => setConnectIp(e.target.value)}
                  placeholder="kafka-connect-host"
                />
              </div>
              <div>
                <Tooltip>
                  <TooltipTrigger asChild>
                    <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                      Port Kafka Connect *
                    </Label>
                  </TooltipTrigger>
                  <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
                    Port REST Kafka Connect (contoh umum: 8083 atau 18083).
                  </TooltipContent>
                </Tooltip>
                <Input
                  type="text"
                  className="mt-1 bg-background font-mono text-sm"
                  value={connectPort}
                  onChange={(e) => setConnectPort(e.target.value)}
                  placeholder="8083"
                />
              </div>
            </div>
          ) : null}

          <div>
            <Tooltip>
              <TooltipTrigger asChild>
                <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                  Output Format *
                </Label>
              </TooltipTrigger>
              <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
                {kafkaSinkFieldHoverDocs.outputFormat}
              </TooltipContent>
            </Tooltip>
            <Select value={outputFormat} onValueChange={(value) => handleOutputFormatChange(value as OutputFormat)}>
              <SelectTrigger className="mt-1 bg-background font-mono text-sm">
                <SelectValue placeholder="Pilih output format" />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="normal">Source</SelectItem>
                <SelectItem value="flat">Flattened</SelectItem>
              </SelectContent>
            </Select>
            <p className="mt-1 text-xs text-muted-foreground">
              Flat JSON memakai custom SMT di Kafka Connect engine dan hanya aktif untuk connector ini.
            </p>
            {outputFormat === "flat" ? (
              <div className="mt-2 rounded-md border border-border/70 bg-muted/20 p-2">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <p className={`text-xs ${flatPluginStatusClassName(flatPluginStatus)}`}>
                    {flatPluginMessage || "Flat JSON wajib punya plugin JsonDebeziumFlatten di Kafka Connect target."}
                  </p>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-7 px-2 text-[11px]"
                    disabled={flatPluginStatus === "checking" || !connectIp.trim() || !connectPort.trim()}
                    onClick={() => checkFlatJsonPlugin(`${connectIp.trim()}:${connectPort.trim()}`)}
                  >
                    {flatPluginStatus === "checking" ? "Checking..." : "Cek Plugin"}
                  </Button>
                </div>
                <p className="mt-1 text-xs text-muted-foreground">
                  Jika plugin belum ada, gunakan Add Source Flat JSON Configuration lalu pilih Source/Normal di Sink Kafka.
                </p>
              </div>
            ) : null}
          </div>

          {essentialFields.map(renderField)}

          <div className="space-y-3">
            {renderSecuritySection("source", "Source Kafka Security", sourceSecurity)}
            {renderSecuritySection("target", "Target Kafka Security", targetSecurity)}
          </div>

          <Collapsible open={isOptionalOpen} onOpenChange={setIsOptionalOpen}>
            <CollapsibleTrigger asChild>
              <Button
                type="button"
                variant="outline"
                className="w-full justify-between font-medium hover:bg-primary/10 hover:text-primary"
              >
                Field Tambahan (Opsional)
                <ChevronDown
                  className={`h-4 w-4 transition-transform ${isOptionalOpen ? "rotate-180" : ""}`}
                />
              </Button>
            </CollapsibleTrigger>
            <CollapsibleContent className="space-y-3 pt-3">
              {visibleOptionalFields.map(renderField)}
            </CollapsibleContent>
          </Collapsible>
        </div>
      </ScrollArea>

      <Button className="mt-4 w-full" onClick={handleSubmit} disabled={isSubmitting}>
        <Send className="mr-2 h-4 w-4" />
        {isSubmitting
          ? mode === "edit"
            ? "Saving..."
            : "Applying..."
          : mode === "edit"
            ? "Save Configuration"
            : "Apply Configuration"}
      </Button>
    </div>
  );
}
