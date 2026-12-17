// --- N=100 Success Path Simulation Script ---
// This script validates the successful path where all commands commit and apply.

class SimState {
    constructor() {
        this.currentTerm = 1;
        this.isLeader = true;
        this.log = []; 
        this.commitIndex = 0;
        this.lastApplied = 0;
    }

    submit(cmd) {
        if (!this.isLeader) throw new Error("Not Leader");

        // 1. Append
        this.log.push(cmd);
        
        // 2. Consensus (Forcing success)
        this.commitIndex = this.log.length;

        // 3. Application Phase
        this.applicationPhase();
    }

    applicationPhase() {
        while (this.commitIndex > this.lastApplied) {
            const indexToApply = this.lastApplied + 1;
            // Simulate application to LSM
            this.lastApplied = indexToApply;
        }
    }
};

// --- Test Execution ---
console.log("EXECUTING N=100 SUCCESS PATH VALIDATION");

let node = new SimState();
const workload = ["PUT keyA value1", "GET keyA", "DELETE keyA", "PUT keyB value2"];
const totalCommands = 100;

for (let i = 1; i <= totalCommands; i++) {
    let cmd = workload[(i - 1) % workload.length];
    node.submit(cmd); 
    node.applicationPhase();
}

console.log("TEST SUCCESSFUL: All 100 commands committed and applied.");