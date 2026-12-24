import { tasks } from '../contract/tasks';
import { on } from '../support/brokers';

on('redis', tasks);
