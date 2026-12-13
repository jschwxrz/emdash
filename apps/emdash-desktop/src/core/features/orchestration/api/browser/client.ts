import type { ContractClient } from '@emdash/wire/rpc';
import { domainClient } from '@core/primitives/wire/browser/connection';
import { orchestrationDomain, orchestrationContract } from '../contract';

export function getOrchestrationClient() {
  return domainClient<ContractClient<typeof orchestrationContract>>(
    orchestrationDomain,
    orchestrationContract
  );
}
