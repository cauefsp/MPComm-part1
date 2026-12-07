import hashlib
import random

ACCOUNTS_PER_BRANCH = 3


def account_name(branch, index):
    return 'AG' + str(branch) + '-' + str(index)


def format_command(command):
    return ' '.join(str(field) for field in command)


def format_cents(cents):
    return '{:.2f}'.format(cents / 100)


class Bank:
    def __init__(self):
        self.balances = {}

    def apply(self, command):
        operation, account = command[0], command[1]
        if operation == 'OPEN':
            if account in self.balances:
                return 'ERROR account exists'
            self.balances[account] = 0
            return 'OK'
        if account not in self.balances:
            return 'ERROR no such account'
        if operation == 'DEPOSIT':
            self.balances[account] += command[2]
        elif operation == 'WITHDRAW':
            if self.balances[account] < command[2]:
                return 'DENIED insufficient funds'
            self.balances[account] -= command[2]
        elif operation == 'INTEREST':
            self.balances[account] = self.balances[account] * (100 + command[2]) // 100
        elif operation == 'FEE':
            self.balances[account] -= min(self.balances[account], command[2])
        return 'balance ' + format_cents(self.balances[account])

    def digest(self):
        return hashlib.sha256(repr(sorted(self.balances.items())).encode()).hexdigest()[:12]


class CommandGenerator:
    def __init__(self, branch):
        self.branch = branch
        self.opened = 0

    def next_command(self):
        if self.opened == 0 or (self.opened < ACCOUNTS_PER_BRANCH and random.random() < 0.15):
            self.opened += 1
            return ('OPEN', account_name(self.branch, self.opened - 1))
        account = account_name(self.branch, random.randrange(self.opened))
        draw = random.random()
        if draw < 0.35:
            return ('DEPOSIT', account, random.randrange(1, 50) * 100)
        if draw < 0.65:
            return ('WITHDRAW', account, random.randrange(1, 50) * 100)
        if draw < 0.75:
            return ('INTEREST', account, random.choice([1, 2, 5]))
        if draw < 0.82:
            return ('FEE', account, random.choice([250, 500]))
        return ('BALANCE', account)
