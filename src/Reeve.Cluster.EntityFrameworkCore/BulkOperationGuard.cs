using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;

namespace Reeve.Cluster.EntityFrameworkCore;

internal sealed class BulkOperationGuard : IQueryExpressionInterceptor, IDbCommandInterceptor
{
    internal const string CheckedTag = "reeve-cluster: bulk operation checked";

    private static readonly MethodInfo TagWithDefinition =
        new Func<IQueryable<object>, string, IQueryable<object>>(EntityFrameworkQueryableExtensions.TagWith).Method.GetGenericMethodDefinition();

    public static BulkOperationGuard Instance { get; } = new();

    private BulkOperationGuard()
    {
    }

    public Expression QueryCompilationStarting(Expression queryExpression, QueryExpressionEventData eventData)
    {
        var bulk = queryExpression as MethodCallExpression;
        if (bulk is null || !IsBulkOperation(bulk.Method) || bulk.Arguments.Count == 0)
        {
            return queryExpression;
        }

        var context = eventData.Context;
        var mapping = context?.GetService<IDbContextOptions>()
            .FindExtension<ClusterCaptureOptionsExtension>()?.Mapping;
        if (context is null || mapping is null || IsMarked(bulk.Arguments[0]))
        {
            return queryExpression;
        }

        Check(bulk, context.Model, mapping);
        return Checked(bulk);
    }

    public InterceptionResult<int> NonQueryExecuting(DbCommand command, CommandEventData eventData, InterceptionResult<int> result)
    {
        RefuseUnchecked(command, eventData);
        return result;
    }

    public ValueTask<InterceptionResult<int>> NonQueryExecutingAsync(DbCommand command, CommandEventData eventData, InterceptionResult<int> result, CancellationToken cancellationToken = default)
    {
        RefuseUnchecked(command, eventData);
        return ValueTask.FromResult(result);
    }

    private static void Check(MethodCallExpression bulk, IModel model, IClusterMapping mapping)
    {
        var rootType = bulk.Method.GetGenericArguments()[0];
        if (IsExecuteDelete(bulk.Method))
        {
            if (MappedTypeOf(mapping, rootType) is { } deleted)
            {
                throw Refusal(deleted);
            }

            return;
        }

        var selectors = TryGetSelectors(bulk);
        if (selectors is null)
        {
            if (MappedTypeOf(mapping, rootType) is { } unreadable)
            {
                throw Refusal(unreadable);
            }

            return;
        }

        foreach (var selector in selectors)
        {
            if (!TryGetTarget(model, selector.Body, out var entityType, out var name))
            {
                if (MappedTypeOf(mapping, rootType) is { } unresolved)
                {
                    throw Refusal(unresolved);
                }

                continue;
            }

            if (CapturedWriteType(mapping, entityType, name) is { } captured)
            {
                throw Refusal(captured);
            }
        }
    }

    [UnconditionalSuppressMessage("Trimming", "IL2060", Justification = "TagWith's type parameter has no DynamicallyAccessedMembers requirement.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "EF Core calls a query expression interceptor only while it compiles a query, which needs dynamic code: a NativeAOT application runs queries precompiled at build time, in a JIT-compiled process, and throws for any other.")]
    private static MethodCallExpression Checked(MethodCallExpression bulk)
    {
        var source = bulk.Arguments[0];
        var tagWith = TagWithDefinition.MakeGenericMethod(bulk.Method.GetGenericArguments()[0]);
        return bulk.Update(bulk.Object, [Expression.Call(tagWith, source, Expression.Constant(CheckedTag)), .. bulk.Arguments.Skip(1)]);
    }

    private static void RefuseUnchecked(DbCommand command, CommandEventData eventData)
    {
        if (eventData.CommandSource is not (CommandSource.ExecuteUpdate or CommandSource.ExecuteDelete)
            || eventData.Context?.GetService<IDbContextOptions>().FindExtension<ClusterCaptureOptionsExtension>() is null
            || HasTag(command.CommandText, CheckedTag)
            || HasTag(command.CommandText, ReeveClusterQueryableExtensions.AppendedToChangeLogTag))
        {
            return;
        }

        throw new InvalidOperationException(
            "A bulk operation (ExecuteUpdate/ExecuteDelete) in a context with the capture runs a query that the bulk guard never checked: "
            + "EF Core compiled it from a context without UseReeveClusterCapture, typically when it precompiled the application's "
            + "queries for NativeAOT from a design-time context that lacks the capture. Precompile from a context that has it, or "
            + "append the changed aggregates with IChangeLog.AppendAsync and mark the query with .AppendedToChangeLog(). Nothing was written.");
    }

    private static bool HasTag(string commandText, string tag)
    {
        foreach (var line in commandText.AsSpan().EnumerateLines())
        {
            if (!line.StartsWith("--", StringComparison.Ordinal))
            {
                return false;
            }

            if (line[2..].Trim().Equals(tag, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsBulkOperation(MethodInfo method) =>
        method.DeclaringType == typeof(EntityFrameworkQueryableExtensions)
        && method.IsGenericMethod
        && (IsExecuteDelete(method) || IsExecuteUpdate(method));

    private static bool IsExecuteDelete(MethodInfo method) => method.Name == nameof(EntityFrameworkQueryableExtensions.ExecuteDelete);

    private static bool IsExecuteUpdate(MethodInfo method) => method.Name == nameof(EntityFrameworkQueryableExtensions.ExecuteUpdate);

    private static Type? MappedTypeOf(IClusterMapping mapping, Type type) =>
        mapping.Find(type)?.EntityType ?? mapping.Entities.FirstOrDefault(e => type.IsAssignableFrom(e.EntityType))?.EntityType;

    private static Type? CapturedWriteType(IClusterMapping mapping, IEntityType entityType, string name)
    {
        if (entityType.IsOwned() || entityType.FindNavigation(name)?.TargetEntityType.IsOwned() == true)
        {
            var root = entityType;
            while (root.IsOwned())
            {
                root = root.FindOwnership()!.PrincipalEntityType;
            }

            return MappedTypeOf(mapping, root.ClrType);
        }

        var maps = mapping.Find(entityType.ClrType) is { } own
            ? new[] { own }
            : mapping.Entities.Where(e => entityType.ClrType.IsAssignableFrom(e.EntityType)).ToArray();
        var property = entityType.FindProperty(name);
        var isKey = property is not null && (property.IsPrimaryKey() || property.IsForeignKey());
        return maps.FirstOrDefault(map => isKey || EntryCapture.IsCounted(map, name))?.EntityType;
    }

    private static List<LambdaExpression>? TryGetSelectors(MethodCallExpression bulk)
    {
        if (bulk.Arguments.Count < 2)
        {
            return null;
        }

        var setters = Unwrap(bulk.Arguments[1]) as NewArrayExpression;
        if (setters is null || setters.Expressions.Count == 0)
        {
            return null;
        }

        var selectors = new List<LambdaExpression>();
        foreach (var setter in setters.Expressions)
        {
            var tuple = Unwrap(setter) as NewExpression;
            if (tuple is null || tuple.Arguments.Count < 2 || GetLambda(tuple.Arguments[0]) is not { } selector)
            {
                return null;
            }

            selectors.Add(selector);
        }

        return selectors;
    }

    private static LambdaExpression? GetLambda(Expression expression)
    {
        expression = Unwrap(expression);
        if (expression is LambdaExpression lambda)
        {
            return lambda;
        }

        var constant = expression as ConstantExpression;
        return constant?.Value as LambdaExpression;
    }

    private static bool TryGetTarget(IModel model, Expression selectorBody, out IEntityType entityType, out string name)
    {
        var expression = Unwrap(selectorBody);
        while (true)
        {
            Type instanceType;
            string member;
            Expression instance;
            if (expression is MemberExpression { Expression: { } owner } memberExpression)
            {
                instance = owner;
                instanceType = owner.Type;
                member = memberExpression.Member.Name;
            }
            else if (expression is MethodCallExpression { Method: { Name: nameof(EF.Property), DeclaringType: { } declaring }, Arguments: [var target, ConstantExpression { Value: string propertyName }] }
                     && declaring == typeof(EF))
            {
                instance = target;
                instanceType = target.Type;
                member = propertyName;
            }
            else
            {
                break;
            }

            if (FindEntityType(model, instanceType) is { } found)
            {
                entityType = found;
                name = member;
                return true;
            }

            expression = Unwrap(instance);
        }

        entityType = null!;
        name = null!;
        return false;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2067", Justification = "FindEntityType looks the type up by name and reads none of its members; an entity type's members are kept by the model that declares it.")]
    private static IEntityType? FindEntityType(IModel model, Type type) => model.FindEntityType(type);

    private static Expression Unwrap(Expression expression)
    {
        while (expression is UnaryExpression unary && unary.NodeType is ExpressionType.Quote or ExpressionType.Convert or ExpressionType.ConvertChecked)
        {
            expression = unary.Operand;
        }

        return expression;
    }

    private static bool IsMarked(Expression source)
    {
        var call = source as MethodCallExpression;
        while (call is not null)
        {
            if (call.Method.DeclaringType == typeof(EntityFrameworkQueryableExtensions)
                && call.Method.Name == nameof(EntityFrameworkQueryableExtensions.TagWith)
                && call.Arguments.Count > 1)
            {
                var constant = call.Arguments[1] as ConstantExpression;
                if (Equals(constant?.Value, ReeveClusterQueryableExtensions.AppendedToChangeLogTag))
                {
                    return true;
                }
            }

            if (call.Arguments.Count == 0)
            {
                return false;
            }

            call = call.Arguments[0] as MethodCallExpression;
        }

        return false;
    }

    private static InvalidOperationException Refusal(Type type)
    {
        var name = type.FullName ?? type.Name;
        return new InvalidOperationException($"Bulk operation on mapped entity type {name} is not captured: the change log does not see this ExecuteUpdate/ExecuteDelete, which writes a counted or key column or deletes. Append the changed aggregates with IChangeLog.AppendAsync in the same transaction and mark the query with .AppendedToChangeLog().");
    }
}
