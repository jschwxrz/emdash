import { toast } from '@emdash/ui/react/primitives';
import { getOrchestrationClient } from '@core/features/orchestration/api/browser/client';
import { runNotificationOpenHandler } from '@core/primitives/notifications/browser/open-handlers';

export async function openLinkedConversation(conversationId: string, targetId: string) {
  const id = 'open-conversation-' + targetId;
  try {
    const client = await getOrchestrationClient();
    // Main verifies both ends of a cross-project link against the saved delegation.
    const target = await client.resolve({ conversationId, targetId });
    if (!target || target.conversationId !== targetId) {
      toast.error('This conversation is unavailable', { id });
      return;
    }
    runNotificationOpenHandler({ kind: 'task', ...target }, targetId);
  } catch {
    toast.error('Could not open the conversation', { id });
  }
}
