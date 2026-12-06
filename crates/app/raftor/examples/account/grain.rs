//! The `Account` example grain: exclusive deposits and withdrawals, shared balance reads.

use raftor::ExclusiveContext;
use raftor::SharedContext;

/// The persisted state of an account.
#[derive(Debug, Default, PartialEq, Eq, raftor::Message)]
pub struct AccountState {
    /// Current balance in cents.
    #[id(1)]
    pub balance: u64,
    /// How many deposits and withdrawals succeeded.
    #[id(2)]
    pub operations: u64,
}

/// Why a withdrawal was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccountError {
    /// The balance, in cents, is lower than the requested amount.
    InsufficientFunds {
        /// The balance at the time of the request.
        balance: u64,
    },
}

impl std::fmt::Display for AccountError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InsufficientFunds { balance } => write!(f, "only {balance} cents available"),
        }
    }
}

/// A bank account. All its data is in [`AccountState`]; the grain value itself is empty.
#[derive(Default)]
pub struct Account;

#[raftor::grain(type_id = 1, interface = 0x1001, version = 1, state = AccountState)]
impl Account {
    /// Add `amount` cents and return the new balance.
    #[method(id = 1)]
    fn deposit(&mut self, ctx: &mut ExclusiveContext<'_, Self>, amount: u64) -> u64 {
        let state = ctx.state_mut();
        state.balance += amount;
        state.operations += 1;

        state.balance
    }

    /// Take `amount` cents out and return the new balance, or refuse if it would go negative.
    #[method(id = 2)]
    fn withdraw(
        &mut self,
        ctx: &mut ExclusiveContext<'_, Self>,
        amount: u64,
    ) -> Result<u64, AccountError> {
        let balance = ctx.state().balance;
        if balance < amount {
            return Err(AccountError::InsufficientFunds { balance });
        }

        let state = ctx.state_mut();
        state.balance -= amount;
        state.operations += 1;

        Ok(state.balance)
    }

    /// The current balance in cents.
    #[method(id = 3)]
    fn balance(&self, ctx: &SharedContext<'_, Self>) -> u64 {
        ctx.state().balance
    }
}
