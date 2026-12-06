using System.Reflection;
using System.Reflection.Emit;

namespace Arch;

internal static class StaticFieldLoads
{
    private const BindingFlags Declared = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;

    private static readonly Dictionary<short, OpCode> ByValue = typeof(OpCodes)
        .GetFields(BindingFlags.Public | BindingFlags.Static)
        .Select(f => (OpCode)f.GetValue(null)!)
        .ToDictionary(o => o.Value);

    public static (Module Module, int Token) Key(FieldInfo field) => (field.Module, field.MetadataToken);

    public static IEnumerable<(Module Module, int Token)> In(Assembly assembly, Func<Type, bool> skip)
    {
        foreach (var type in assembly.GetTypes().Where(t => !skip(t)))
        {
            foreach (var method in type.GetMethods(Declared).Cast<MethodBase>().Concat(type.GetConstructors(Declared)))
            {
                foreach (var field in LoadedBy(method))
                {
                    yield return Key(field);
                }
            }
        }
    }

    private static List<FieldInfo> LoadedBy(MethodBase method)
    {
        var fields = new List<FieldInfo>();
        var il = method.GetMethodBody()?.GetILAsByteArray();
        if (il is null)
        {
            return fields;
        }

        var typeArguments = method.DeclaringType is { IsGenericType: true } declaring ? declaring.GetGenericArguments() : null;
        var methodArguments = method.IsGenericMethod ? method.GetGenericArguments() : null;
        var at = 0;
        while (at < il.Length)
        {
            var value = (short)il[at++];
            if (value == 0xFE)
            {
                value = unchecked((short)(0xFE00 | il[at++]));
            }

            var op = ByValue[value];
            if (op == OpCodes.Ldsfld || op == OpCodes.Ldsflda)
            {
                fields.Add(method.Module.ResolveField(BitConverter.ToInt32(il, at), typeArguments, methodArguments)!);
            }

            at += OperandSize(op.OperandType, il, at);
        }

        return fields;
    }

    private static int OperandSize(OperandType operand, byte[] il, int at) =>
        operand switch
        {
            OperandType.InlineNone => 0,
            OperandType.ShortInlineBrTarget or OperandType.ShortInlineI or OperandType.ShortInlineVar => 1,
            OperandType.InlineVar => 2,
            OperandType.InlineI8 or OperandType.InlineR => 8,
            OperandType.InlineSwitch => 4 + (4 * BitConverter.ToInt32(il, at)),
            _ => 4,
        };
}
