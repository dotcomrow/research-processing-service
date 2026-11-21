export class FailureCircuit {
  private readonly openUntil = new Map<string, number>();

  isOpen(scope: string, now = Date.now()): boolean {
    const until = this.openUntil.get(scope) ?? 0;
    if (until <= now) {
      this.openUntil.delete(scope);
      return false;
    }
    return true;
  }

  recordFailure(scope: string, cooldownMs: number, now = Date.now()): void {
    this.openUntil.set(scope, now + cooldownMs);
  }

  recordSuccess(scope: string): void {
    this.openUntil.delete(scope);
  }
}
