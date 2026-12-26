using System;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Microsoft.Extensions.Options;

namespace GraphlessDB.Verification.Tests
{
#pragma warning disable CA1852 // Reason: DispatchProxy makes a subclass at run time.
    internal class Fake : DispatchProxy
#pragma warning restore CA1852
    {
        private Func<string, object?[], object?> _onCall = null!;

        public static T Of<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Func<string, object?[], object?> onCall)
            where T : class
        {
            var fake = Create<T, Fake>();
            ((Fake)(object)fake)._onCall = onCall;
            return fake;
        }

        public static IOptionsSnapshot<T> Options<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)] T>(T value)
            where T : class
        {
            return Of<IOptionsSnapshot<T>>((_, _) => value);
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            return _onCall(targetMethod!.Name, args!);
        }
    }
}
