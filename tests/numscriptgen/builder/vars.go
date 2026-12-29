package builder

type var_[T ExprType] struct {
	alloc func(env *env) string
}

type anyVar interface {
	anyVar()
}

func (*Var[T]) anyVar() {}

type VarsEnv struct {
	bindings map[anyVar]string
}

type Var[T ExprType] var_[ExprType]

func NewAccountVar() Var[ExprTypeAccount] {
	return Var[ExprTypeAccount]{
		alloc: func(env *env) string {
			id := env.accountsPool.getFreshId()

			return accountToName(id)
		},
	}
}

func (v VarsEnv) FillAccount(var_ *Var[ExprTypeAccount], account string) (string, string) {
	name := v.bindings[anyVar(var_)]

	return name, account
}
