import type {
  ChatItem,
  ChatAgentMessage,
  ChatConversation,
  TranscriptTurn,
  ToolNode,
} from '@/model';

export type ConversationActivity = {
  rows: readonly Omit<ChatConversation, 'kind' | 'id'>[];
  messages: readonly (Pick<
    ChatAgentMessage,
    'conversationId' | 'title' | 'providerId' | 'available'
  > & {
    promptId: string;
    report?: { sourcePromptId: string; text: string; status: string; truncated: boolean };
  })[];
};

// A host record is the only source of a row. Tool arguments can locate a
// recorded operation during provider replay, but never supply its destination.
export function indexConversationActivity(activity: ConversationActivity) {
  const prompts = new Map<string, ChatConversation[]>();
  const requests = new Map<string, ChatConversation>();
  const messages = new Map<string, ConversationActivity['messages'][number][]>();
  const reportPrompts = new Map<string, string>();
  for (const entry of activity.messages) {
    const list = messages.get(entry.promptId) ?? [];
    list.push(entry);
    messages.set(entry.promptId, list);
    if (entry.report) reportPrompts.set(entry.report.sourcePromptId, entry.promptId);
  }
  for (const record of activity.rows) {
    const row: ChatConversation = {
      ...record,
      kind: 'conversation',
      id: 'conversation:' + record.conversationId,
    };
    const list = prompts.get(row.callerPromptId) ?? [];
    list.push(row);
    prompts.set(row.callerPromptId, list);
    requests.set(row.clientRequestId, row);
  }
  return { prompts, requests, messages, reportPrompts };
}

export type ActivityIndex = ReturnType<typeof indexConversationActivity>;

export function isDelivery(item: TranscriptTurn['items'][number], index?: ActivityIndex) {
  return (
    item.kind === 'message' &&
    item.role === 'user' &&
    !item.attachments?.length &&
    ((!item.text && !!(item.promptId || item.replayReportRef)) ||
      (!!item.promptId && index?.messages.has(item.promptId)))
  );
}

const launchTool = /(?:^|[.:_\s])emdash[.:_\s]+(?:start_conversation|create_task|send_message)$/i;

export function conversationItems(
  turn: TranscriptTurn,
  index?: ActivityIndex
): readonly ChatItem[] {
  if (!index || (!index.requests.size && !index.messages.size)) {
    return turn.items.some((item) => isDelivery(item))
      ? turn.items.filter((item) => !isDelivery(item))
      : turn.items;
  }
  const pending = new Map<string, ChatConversation>();
  const projected: ChatItem[] = [];
  let hasPrompt = false;
  for (const item of turn.items) {
    if (item.kind === 'message' && item.role === 'user' && item.promptId) {
      hasPrompt = true;
      for (const row of index.prompts.get(item.promptId) ?? [])
        pending.set(row.clientRequestId, row);
    }
  }

  // Pull the launches out of grouped calls too, retaining unrelated activity.
  const rendered = new Set<string>();
  const projectTool = (item: ToolNode): ToolNode[] => {
    if (item.children?.length) {
      const children = item.children.flatMap(projectTool);
      if (!children.length && item.kind === 'tool-group') return [];
      return children.length === item.children.length &&
        children.every((child, i) => child === item.children?.[i])
        ? [item]
        : [{ ...item, children }];
    }
    if (item.kind === 'tool-group' || !launchTool.test(item.title)) return [item];
    // Replayed user chunks lack prompt IDs. Only correlate them with a
    // request ID that was recorded independently by the desktop.
    const key = item.clientRequestId;
    if (key && rendered.has(key)) return [];
    const row = key
      ? (hasPrompt ? pending : index.requests).get(key)
      : pending.values().next().value;
    if (!row) return [item];
    pending.delete(row.clientRequestId);
    rendered.add(row.clientRequestId);
    projected.push(row);
    return [];
  };
  for (const item of turn.items) {
    if (isDelivery(item, index) && item.kind === 'message') {
      const key =
        item.promptId ?? (item.replayReportRef && index.reportPrompts.get(item.replayReportRef));
      for (const entry of (key && index.messages.get(key)) || []) {
        const report = entry.report;
        projected.push({
          kind: 'agent-message',
          id: item.id + ':sender:' + (report?.sourcePromptId ?? entry.conversationId),
          conversationId: entry.conversationId,
          providerId: entry.providerId,
          title: entry.title,
          available: entry.available,
          text: report ? report.text + (report.truncated ? '…' : '') : item.text,
          outcome: report?.status,
        });
      }
      continue;
    }
    if ('toolCallId' in item || item.kind === 'tool-group') projected.push(...projectTool(item));
    else projected.push(item);
  }
  // Some providers omit tool calls. Keep the row ahead of the final reply.
  const last = projected.at(-1);
  projected.splice(
    last?.kind === 'message' && last.role === 'assistant' ? projected.length - 1 : projected.length,
    0,
    ...pending.values()
  );
  return projected;
}

// A retried launch can appear in more than one replayed turn. Keep a single
// card at the last attempt, or keep its position in the committed tier.
export function projectConversationRows(
  turns: readonly TranscriptTurn[],
  index?: ActivityIndex,
  committedItems?: ReadonlyMap<string, number>
) {
  if (!index?.requests.size) return;
  const seen = new Set<string>();
  const projected = new Map<TranscriptTurn, readonly ChatItem[]>();
  const unique = (item: ChatItem) => {
    if (item.kind !== 'conversation') return true;
    if (committedItems?.has(item.id) || seen.has(item.id)) return false;
    seen.add(item.id);
    return true;
  };
  for (let i = turns.length - 1; i >= 0; i--) {
    const turn = turns[i];
    const items = conversationItems(turn, index);
    projected.set(
      turn,
      items.some((item) => item.kind === 'conversation') ? items.filter(unique) : items
    );
  }
  return projected;
}
