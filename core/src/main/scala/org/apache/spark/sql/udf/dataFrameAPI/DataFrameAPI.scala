package org.apache.spark.sql.udf.dataFrameAPI

import org.apache.spark.sql.Column
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.execution.aggregate.ScalaUDAF
import org.apache.spark.sql.expressions.UserDefinedAggregateFunction

import scala.reflect.ClassTag

trait DataFrameAPI {
  protected def wrapExpression[E <: Expression : ClassTag](args: Any *): Column = {
    val exprArgs = args.map(_ match {
      case c: Column => c.expr
      case s: String => Column(s).expr
      case e: Expression => e
      case x: Any => Literal(x)
      case null => Literal(null)
    })
    val expressionConstructor = implicitly[ClassTag[E]].runtimeClass.getConstructor(classOf[Seq[Expression]])
    val expressionInstance = expressionConstructor.newInstance(exprArgs).asInstanceOf[E]
    Column(expressionInstance)
  }

  protected def wrapVarArgExpression[E <: Expression: ClassTag](arg: Seq[Any]): Column = {
    val exprArgs = arg.map(_ match {
      case c: Column => c.expr
      case s: String => Column(s).expr
      case e: Expression => e
      case x: Any => Literal(x)
      case null => Literal(null)
    })
    val expressionConstructor = implicitly[ClassTag[E]].runtimeClass.getConstructor(classOf[Seq[Expression]])
    val expressionInstance = expressionConstructor.newInstance(exprArgs).asInstanceOf[E]
    Column(expressionInstance)
  }

  protected def wrapAggregator[A <: UserDefinedAggregateFunction: ClassTag](arg: Any *): Column = {
    val exprArgs = arg.map(_ match {
      case c: Column => c.expr
      case s: String => Column(s).expr
      case e: Expression => e
      case x: Any => Literal(x)
      case null => Literal(null)
    })
    val aggregatorClass = implicitly[ClassTag[A]].runtimeClass
    val aggregatorConstructor = aggregatorClass.getConstructor()
    val aggregatorInstance = aggregatorConstructor.newInstance().asInstanceOf[UserDefinedAggregateFunction]
    val scalaAggregator = ScalaUDAF(exprArgs, aggregatorInstance)
    Column(scalaAggregator)
  }
}
