package proto

import (
	"unicode/utf8"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// ValidInputUTF8 checks all populated protobuf strings, including map keys.
// The iterative walk keeps deeply nested input from exhausting the stack.
func ValidInputUTF8(root protoreflect.Message) bool {
	stack := []protoreflect.Message{root}
	for len(stack) > 0 {
		message := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		valid := true
		message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
			check := func(value protoreflect.Value) bool {
				switch field.Kind() {
				case protoreflect.StringKind:
					return utf8.ValidString(value.String())
				case protoreflect.MessageKind:
					stack = append(stack, value.Message())
				}

				return true
			}
			switch {
			case field.IsMap():
				value.Map().Range(func(key protoreflect.MapKey, item protoreflect.Value) bool {
					if field.MapKey().Kind() == protoreflect.StringKind && !utf8.ValidString(key.String()) {
						valid = false

						return false
					}
					switch field.MapValue().Kind() {
					case protoreflect.StringKind:
						valid = utf8.ValidString(item.String())
					case protoreflect.MessageKind:
						stack = append(stack, item.Message())
					}

					return valid
				})
			case field.IsList():
				list := value.List()
				for i := 0; i < list.Len() && valid; i++ {
					valid = check(list.Get(i))
				}
			default:
				valid = check(value)
			}

			return valid
		})
		if !valid {
			return false
		}
	}

	return true
}
