export interface SessionBinding {
  conversation_id: string;
  thread_id?: string;
  share_url?: string;
  visibility?: string;
  checkout_dir?: string;
  checkout_ref?: string;
  mount_mode?: string;
  external_mount?: boolean;
  external_managed_by?: string;
  external_node_id?: string;
  next_sequence?: number;
  superseded?: boolean;
  reload_required?: boolean;
  last_error?: string;
  last_error_advice?: string;
}

export interface ThreadUser {
  user_id?: string;
  name?: string;
}

export interface WatchWorktree {
  name?: string;
  reference?: string;
}

export interface SessionSummary {
  binding?: SessionBinding;
  pending_count?: number;
  watching?: boolean;
  mounted?: boolean;
  external_mount?: boolean;
  managed_by?: string;
  presence?: ThreadUser[];
  worktrees?: WatchWorktree[];
}

export interface StateSnapshot {
  pid?: number;
  data_dir?: string;
  delta_bin?: string;
  contract_error?: string;
  sessions?: SessionSummary[];
}

export interface StatusPayload extends StateSnapshot {
  bound?: boolean;
  external_mount?: boolean;
  managed_by?: string;
  summary?: SessionSummary;
  state?: StateSnapshot;
}

export interface AuthStatusPayload {
  status?: string;
  account?: {
    login?: string;
    account_id?: string;
  };
  error?: string;
}

export interface OrgItem {
  id: string;
  name: string;
  current?: boolean;
}

export interface OrgListPayload {
  operation?: string;
  organizations?: OrgItem[];
}

export interface JoinPrepareResult {
  thread_id?: string;
  owner?: string;
  directory?: string;
  cli_hint?: string;
}

export interface CallToolResultLike {
  isError?: boolean;
  structuredContent?: Record<string, unknown>;
  content?: Array<{ type?: string; text?: string }>;
}
