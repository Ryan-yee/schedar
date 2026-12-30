import type { DispatchMode, ExecutorType } from '../../types/api';

export const CRON_PRESETS = [
  { label: 'Every min', value: '* * * * *' },
  { label: 'Every 5m', value: '*/5 * * * *' },
  { label: 'Hourly', value: '0 * * * *' },
  { label: 'Daily 02:00', value: '0 2 * * *' },
];

export interface ExecutorFormState {
  // Shell fields
  shellCommand: string;
  shellWorkingDir: string;
  shellArgs: string;
  shellEnv: string;

  // HTTP fields
  httpMethod: string;
  httpUrl: string;
  httpHeaders: string;
  httpBody: string;

  // gRPC fields
  grpcEndpoint: string;
  grpcService: string;
  grpcMethod: string;
  grpcCodec: string;
  grpcPayload: string;

  // Docker fields
  dockerImage: string;
  dockerCommand: string;
  dockerNetwork: string;

  // Kubernetes Job fields
  k8sNamespace: string;
  k8sImage: string;
  k8sCommand: string;
  k8sApiServer: string;

  // SDK fields
  sdkHandler: string;

  // MapReduce guide fields
  mrMaxSubtasks: string;
  mrEnableReduce: boolean;
  mrReduceCommand: string;
  mrReduceArgs: string;
  mrReduceUrl: string;
  mrReduceHandler: string;
}

export function defaultExecutorFormState(): ExecutorFormState {
  return {
    shellCommand: '',
    shellWorkingDir: '',
    shellArgs: '',
    shellEnv: '',
    httpMethod: 'POST',
    httpUrl: '',
    httpHeaders: '',
    httpBody: '',
    grpcEndpoint: '',
    grpcService: '',
    grpcMethod: '',
    grpcCodec: 'json',
    grpcPayload: '{}',
    dockerImage: '',
    dockerCommand: '',
    dockerNetwork: '',
    k8sNamespace: 'default',
    k8sImage: '',
    k8sCommand: '',
    k8sApiServer: '',
    sdkHandler: '',
    mrMaxSubtasks: '',
    mrEnableReduce: false,
    mrReduceCommand: '/bin/sh',
    mrReduceArgs: '-c\ncat',
    mrReduceUrl: '',
    mrReduceHandler: '',
  };
}

export function parseJsonObject(raw: string, label: string): Record<string, unknown> {
  const trimmed = raw.trim();
  if (!trimmed) return {};
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch (err) {
    throw new Error(`Invalid JSON in ${label}: ${(err as Error).message}`);
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(`${label} must be a JSON object.`);
  }
  return parsed as Record<string, unknown>;
}

export function extractExecutorFields(
  type: ExecutorType,
  cfg: Record<string, unknown>
): ExecutorFormState {
  const next = defaultExecutorFormState();

  if (type === 'http') {
    next.httpMethod = typeof cfg.method === 'string' ? cfg.method : 'POST';
    next.httpUrl = typeof cfg.url === 'string' ? cfg.url : '';
    next.httpHeaders = cfg.headers ? JSON.stringify(cfg.headers, null, 2) : '';
    next.httpBody =
      cfg.body === undefined || cfg.body === null
        ? ''
        : typeof cfg.body === 'string'
          ? cfg.body
          : JSON.stringify(cfg.body, null, 2);
  } else if (type === 'grpc') {
    next.grpcEndpoint = typeof cfg.endpoint === 'string' ? cfg.endpoint : '';
    next.grpcService = typeof cfg.service === 'string' ? cfg.service : '';
    next.grpcMethod = typeof cfg.method === 'string' ? cfg.method : '';
    next.grpcCodec = typeof cfg.codec === 'string' ? cfg.codec : 'json';
    next.grpcPayload = cfg.payload !== undefined ? JSON.stringify(cfg.payload, null, 2) : '{}';
  } else if (type === 'docker') {
    next.dockerImage = typeof cfg.image === 'string' ? cfg.image : '';
    next.dockerCommand = Array.isArray(cfg.command) ? cfg.command.map(String).join('\n') : '';
    next.dockerNetwork = typeof cfg.network === 'string' ? cfg.network : '';
  } else if (type === 'k8s_job') {
    next.k8sNamespace = typeof cfg.namespace === 'string' ? cfg.namespace : 'default';
    next.k8sImage = typeof cfg.image === 'string' ? cfg.image : '';
    next.k8sCommand = Array.isArray(cfg.command) ? cfg.command.map(String).join('\n') : '';
    next.k8sApiServer = typeof cfg.api_server === 'string' ? cfg.api_server : '';
  } else if (type === 'sdk') {
    next.sdkHandler = typeof cfg.handler === 'string' ? cfg.handler : '';
  } else {
    next.shellCommand = typeof cfg.command === 'string' ? cfg.command : '';
    next.shellArgs = Array.isArray(cfg.args) ? cfg.args.map(String).join('\n') : '';
    next.shellWorkingDir = typeof cfg.working_dir === 'string' ? cfg.working_dir : '';
    next.shellEnv = cfg.env ? JSON.stringify(cfg.env, null, 2) : '';
  }

  next.mrMaxSubtasks =
    typeof cfg.max_subtasks === 'number' && Number.isFinite(cfg.max_subtasks)
      ? String(cfg.max_subtasks)
      : '';
  const rc = cfg.reduce_config;
  if (rc && typeof rc === 'object' && !Array.isArray(rc)) {
    const rObj = rc as Record<string, unknown>;
    next.mrEnableReduce = true;
    next.mrReduceCommand = typeof rObj.command === 'string' ? rObj.command : '/bin/sh';
    next.mrReduceArgs = Array.isArray(rObj.args) ? rObj.args.map(String).join('\n') : '';
    next.mrReduceUrl = typeof rObj.url === 'string' ? rObj.url : '';
    next.mrReduceHandler = typeof rObj.handler === 'string' ? rObj.handler : '';
  }

  return next;
}

export function buildExecutorConfig(
  executorType: ExecutorType,
  dispatchMode: DispatchMode,
  state: ExecutorFormState
): Record<string, unknown> {
  const attachMapReduce = (cfg: Record<string, unknown>): Record<string, unknown> => {
    if (dispatchMode !== 'map_reduce') return cfg;
    const out = { ...cfg };
    const parsedMax = Number.parseInt(state.mrMaxSubtasks, 10);
    if (Number.isFinite(parsedMax) && parsedMax > 0) {
      out.max_subtasks = parsedMax;
    }
    if (state.mrEnableReduce) {
      if (executorType === 'http') {
        if (!state.mrReduceUrl.trim()) throw new Error('Reduce HTTP URL is required.');
        out.reduce_config = { method: 'POST', url: state.mrReduceUrl.trim() };
      } else if (executorType === 'sdk') {
        if (!state.mrReduceHandler.trim()) throw new Error('Reduce SDK handler name is required.');
        out.reduce_config = { handler: state.mrReduceHandler.trim() };
      } else {
        if (!state.mrReduceCommand.trim()) throw new Error('Reduce shell command is required.');
        const args = state.mrReduceArgs
          .split('\n')
          .map((line) => line.replace(/\r$/, ''))
          .filter((line) => line.length > 0);
        out.reduce_config = { command: state.mrReduceCommand.trim(), args };
      }
    }
    return out;
  };

  if (executorType === 'sdk') {
    const handler = state.sdkHandler.trim();
    if (!handler) throw new Error('SDK handler name is required.');
    return attachMapReduce({ handler });
  }

  if (executorType === 'http') {
    const url = state.httpUrl.trim();
    if (!url) throw new Error('HTTP URL is required.');
    const cfg: Record<string, unknown> = { method: state.httpMethod, url };
    const headers = parseJsonObject(state.httpHeaders, 'HTTP headers');
    if (Object.keys(headers).length > 0) cfg.headers = headers;
    const bodyRaw = state.httpBody.trim();
    if (bodyRaw) {
      try {
        cfg.body = JSON.parse(bodyRaw);
      } catch {
        cfg.body = bodyRaw;
      }
    }
    return attachMapReduce(cfg);
  }

  if (executorType === 'grpc') {
    const endpoint = state.grpcEndpoint.trim();
    const method = state.grpcMethod.trim();
    if (!endpoint || !method) throw new Error('gRPC endpoint and method are required.');
    const cfg: Record<string, unknown> = {
      endpoint,
      service: state.grpcService.trim(),
      method,
      codec: state.grpcCodec,
    };
    const payloadRaw = state.grpcPayload.trim();
    if (payloadRaw) {
      cfg.payload =
        state.grpcCodec === 'raw_base64'
          ? payloadRaw
          : parseJsonObject(payloadRaw, 'gRPC payload');
    }
    return attachMapReduce(cfg);
  }

  if (executorType === 'docker') {
    const image = state.dockerImage.trim();
    if (!image) throw new Error('Docker image is required.');
    const cfg: Record<string, unknown> = { image };
    const command = state.dockerCommand
      .split('\n')
      .map((line) => line.replace(/\r$/, ''))
      .filter((line) => line.length > 0);
    if (command.length > 0) cfg.command = command;
    if (state.dockerNetwork.trim()) cfg.network = state.dockerNetwork.trim();
    return attachMapReduce(cfg);
  }

  if (executorType === 'k8s_job') {
    const image = state.k8sImage.trim();
    if (!image) throw new Error('Kubernetes Job image is required.');
    const cfg: Record<string, unknown> = {
      namespace: state.k8sNamespace.trim() || 'default',
      image,
    };
    const command = state.k8sCommand
      .split('\n')
      .map((line) => line.replace(/\r$/, ''))
      .filter((line) => line.length > 0);
    if (command.length > 0) cfg.command = command;
    if (state.k8sApiServer.trim()) cfg.api_server = state.k8sApiServer.trim();
    return attachMapReduce(cfg);
  }

  const command = state.shellCommand.trim();
  if (!command) throw new Error('Shell command is required.');
  const args = state.shellArgs
    .split('\n')
    .map((line) => line.replace(/\r$/, ''))
    .filter((line) => line.length > 0);
  const cfg: Record<string, unknown> = { command, args };
  if (state.shellWorkingDir.trim()) cfg.working_dir = state.shellWorkingDir.trim();
  const env = parseJsonObject(state.shellEnv, 'Shell env');
  if (Object.keys(env).length > 0) cfg.env = env;
  return attachMapReduce(cfg);
}
